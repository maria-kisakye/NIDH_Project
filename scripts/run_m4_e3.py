"""NIDH E3: 200 active read virtual users + simultaneous E1-rate ingestion.

Python standard library only. Operates on synthetic NIDH data. Reuses the E1
baseline's measured ingest/Annex-C pipeline; does not change DB or queue state
except for the expected ingestion data and read-audit entries.
"""
from __future__ import annotations
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import random
import re
import subprocess
import sys
import threading
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

try:
    import run_m4_e1 as e1
except ImportError as exc:
    raise SystemExit('scripts/run_m4_e1.py missing. Install the already-verified E1 runner first.') from exc

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / 'evidence' / 'm4' / 'e3'
CHILD_STATE = ROOT / 'evidence' / 'm4' / 'e1' / '_child_counter.json'
DASHBOARD_TOTAL = re.compile(rb'Total stored vaccination records:\s*([\d,]+)')


def load_national_key() -> str:
    existing = os.getenv('NIDH_NATIONAL_KEY', '').strip()
    if existing:
        return existing
    env_file = ROOT / '.env'
    if not env_file.is_file():
        raise RuntimeError('Missing .env file: configure NIDH_NATIONAL_KEY locally. Never expose it in logs.')
    for line in env_file.read_text(encoding='utf-8-sig').splitlines():
        line = line.strip()
        if line.startswith('export '):
            line = line[7:]
        if not line or line.startswith('#') or '=' not in line:
            continue
        name, value = line.split('=', 1)
        if name.strip() == 'NIDH_NATIONAL_KEY':
            value = value.strip().strip('"\'')
            if len(value) >= 16:
                return value
    raise RuntimeError('NIDH_NATIONAL_KEY is missing or too short in .env; the national-read role is required.')


def read_http(url: str, key: str | None = None, timeout: float = 15.0):
    headers = {'Accept': 'text/html,application/json'}
    if key:
        headers['X-NIDH-Key'] = key  # Secret NEVER included in saved request evidence.
    started = time.perf_counter()
    try:
        with urlopen(Request(url, headers=headers, method='GET'), timeout=timeout) as response:
            status = response.status
            body = response.read(256_000)
    except HTTPError as exc:
        status = exc.code
        body = exc.read(512)
    except (TimeoutError, URLError, OSError) as exc:
        return None, None, round((time.perf_counter() - started)*1000, 3), type(exc).__name__
    latency = round((time.perf_counter()-started)*1000, 3)
    return status, body, latency, None


class E3:
    def __init__(self, args):
        self.args = args
        self.duration = 20 if args.mode == 'quick' else 600
        self.vus = 20 if args.mode == 'quick' else 200
        self.think = 2.0 if args.mode == 'quick' else args.think_seconds
        self.n_hot = self.vus * 7 // 10
        self.n_facility = self.vus - self.n_hot
        self.run_id = 'SYN-M4-E3-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:7]
        self.dir = EVIDENCE / self.run_id
        self.dir.mkdir(parents=True, exist_ok=False)
        self.national_key = load_national_key()
        self.lock = threading.Lock()
        self.log_lock = threading.Lock()
        self.inflight = 0
        self.peak_inflight = 0
        self.records: list[dict] = []
        self.count = Counter()
        self.start = 0.0
        self.end = 0.0
        self.end_monitor = threading.Event()
        self.ingestion_result = None
        self.ingestion_error = None

    def note(self, path: Path, row: dict):
        with self.log_lock:
            e1.log_rows(path, [row])

    def preflight(self):
        for route in ('/health','/dashboard','/system/observability'):
            status, _, latency, error = read_http(self.args.url + route, timeout=12)
            if status != 200:
                raise RuntimeError(f'Preflight failed {route}: HTTP={status} error={error} latency={latency}')
        url = self.args.url + '/facilities/SYN-F0001/summary'
        status, body, latency, error = read_http(url, key=self.national_key, timeout=12)
        if status != 200:
            raise RuntimeError(f'Facility endpoint unavailable: HTTP={status} error={error}, response={str(body[:150]) if body else ""}. Rebuild both APIs after installing the read extension.')
        try:
            d = json.loads(body)
            if d['facility_id'] != 'SYN-F0001' or not d['synthetic_only']:
                raise ValueError('Unexpected facility response')
        except Exception as exc:
            raise RuntimeError('Facility endpoint returned unexpected response') from exc
        if e1.compose_sql('SELECT 1;').strip() != '1':
            raise RuntimeError('YSQL preflight query failed')
        print(f'Preflight PASS: dashboard, authenticated synthetic facility summary, gateway, observability and YSQL', flush=True)

    def user(self, uid: int):
        rng = random.Random(20261202 + uid)
        kind = 'hot_dashboard' if uid < self.n_hot else 'facility_summary'
        # Different initial phases simulate 200 ongoing sessions rather than a single artificial burst.
        phase = rng.uniform(0, min(self.think, self.duration/4))
        time.sleep(max(0, self.start + phase - time.monotonic()))
        n = 0
        while time.monotonic() < self.end:
            n += 1
            facility = f'SYN-F{rng.randint(1, 3200//self.args.k):04d}'
            path = '/dashboard' if kind == 'hot_dashboard' else f'/facilities/{facility}/summary'
            with self.lock:
                self.inflight += 1
                self.peak_inflight = max(self.peak_inflight, self.inflight)
            started = time.monotonic()
            status, payload, latency, error = read_http(self.args.url + path,
                    key=self.national_key if kind == 'facility_summary' else None,
                    timeout=self.args.timeout)
            try:
                meaningful = False
                observed_count = None
                if status == 200 and payload:
                    if kind == 'hot_dashboard':
                        match = DASHBOARD_TOTAL.search(payload)
                        if match:
                            observed_count = int(match.group(1).replace(b',', b''))
                            meaningful = True
                    else:
                        try:
                            obj = json.loads(payload)
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            obj = {}
                        meaningful = (obj.get('facility_id') == facility
                                      and isinstance(obj.get('vaccination_count'), int)
                                      and obj.get('synthetic_only') is True)
                        if meaningful:
                            observed_count = obj['vaccination_count']
                row = {'at': e1.utc(), 'elapsed_seconds': round(started-self.start, 3),
                       'virtual_user_id': uid, 'kind': kind, 'request_number': n,
                       'facility_id': facility if kind=='facility_summary' else None,
                       'status': status, 'latency_ms': latency, 'network_error': error,
                       'valid_expected_response': meaningful, 'observed_count': observed_count}
                self.note(self.dir/'read_requests.jsonl', row)
                with self.lock:
                    self.records.append(row)
                    self.count[(kind, str(status), bool(meaningful))] += 1
            finally:
                with self.lock:
                    self.inflight -= 1
            if time.monotonic() >= self.end:
                break
            # 0.8..1.2x think cadence, constant per virtual user regardless of API latency.
            sleep = max(0.0, self.think*rng.uniform(0.8,1.2) - (time.monotonic()-started))
            if sleep: time.sleep(min(sleep,max(0,self.end-time.monotonic())))

    def monitor(self):
        iteration = 0
        while not self.end_monitor.is_set():
            at = e1.utc()
            status, body, latency, error = e1.http(self.args.url+'/system/observability', timeout=10)
            self.note(self.dir/'monitoring.jsonl',{'at':at,'status':status,'latency_ms':latency,'error':error,'data':body})
            if iteration % 2 == 0:
                try:
                    proc = subprocess.run(['docker','stats','--no-stream','--format','{{json .}}'],
                                          cwd=ROOT,text=True,capture_output=True,timeout=20)
                    containers = []
                    if proc.returncode == 0:
                        for line in proc.stdout.splitlines():
                            try: containers.append(json.loads(line))
                            except json.JSONDecodeError: pass
                    self.note(self.dir/'docker_resources.jsonl',{'at':e1.utc(),'containers':containers,
                                  'error':proc.stderr[:200] if proc.returncode else None})
                except Exception as exc:
                    self.note(self.dir/'docker_resources.jsonl',{'at':e1.utc(),'containers':[], 'error':type(exc).__name__})
            iteration += 1
            self.end_monitor.wait(12)

    def background_ingestion(self):
        try:
            e1.EVIDENCE = self.dir / 'background_ingestion'
            e1.STATE = CHILD_STATE  # Preserve cross-run synthetic child-ID reservation.
            cfg = argparse.Namespace(url=self.args.url,k=self.args.k,vax_batch=20,sensor_batch=8,
                      retries=1,timeout=15.0,sample_seconds=12,docker_sample_every=2,
                      drain_seconds=self.args.drain_seconds,allowed_overrun=15)
            vr = 6.0 if self.args.mode=='quick' else 611/self.args.k
            sr = 1.0 if self.args.mode=='quick' else 53/self.args.k
            runner = e1.Runner(cfg,run_number=1,seconds=self.duration,vax_rate=vr,sensor_rate=sr)
            self.ingestion_result = runner.run()
        except Exception as exc:
            self.ingestion_error = f'{type(exc).__name__}: {exc}'
            print('BACKGROUND INGESTION ERROR:', self.ingestion_error, file=sys.stderr, flush=True)

    def finalize(self):
        with self.lock:
            data=list(self.records)
            max_inflight=self.peak_inflight
        hot = [x for x in data if x['kind']=='hot_dashboard']
        fac = [x for x in data if x['kind']=='facility_summary']
        def stats(rows):
            successes=[x for x in rows if x['status']==200 and x['valid_expected_response']]
            return {'requests':len(rows),'http_200_and_valid':len(successes),
                    'http_errors_or_invalid':len(rows)-len(successes),
                    'status_counts':dict(Counter(str(x['status']) for x in rows)),
                    'latency_ms':e1.distribution([x['latency_ms'] for x in rows]),
                    'first_observed_count':next((x['observed_count'] for x in rows if x['observed_count'] is not None),None),
                    'last_observed_count':next((x['observed_count'] for x in reversed(rows) if x['observed_count'] is not None),None)}
        byminute=defaultdict(lambda:{'hot':0,'facility':0,'bad':0})
        for row in data:
            m=int(max(row['elapsed_seconds'],0)//60)+1
            part = byminute[m]
            part['hot' if row['kind']=='hot_dashboard' else 'facility']+=1
            if row['status']!=200 or not row['valid_expected_response']: part['bad']+=1
        mix=round(100*len(hot)/len(data),2) if data else None
        report = {'experiment':'E3 DASHBOARD 200 VIRTUAL USERS + INGESTION' if self.args.mode=='e3' else 'QUICK E3 HARNESS - NOT OFFICIAL E3',
              'run_id':self.run_id,'started_utc':self.started_utc,'ended_utc':e1.utc(),
              'window_seconds':self.duration,'virtual_users':self.vus,
              'client_classes':{'hot_dashboard':self.n_hot,'synthetic_facility_summary':self.n_facility},
              'target_read_mix_percent':{'hot':70,'facility':30},
              'observed_hot_request_share_percent':mix,
              'client_think_seconds_mean_configured':self.think,'read_requests_total_measured':len(data),
              'read_requests_per_second_measured':round(len(data)/self.duration,3),
              'max_simultaneously_in_flight_http_requests_measured':max_inflight,
              'hot_dashboard':stats(hot),'facility_summary':stats(fac),
              'all_requests':stats(data),
              'per_minute_measured':[{'minute':m, **byminute[m]} for m in sorted(byminute)],
              'ingestion_result_file':str(next((self.dir/'background_ingestion').glob('*/result.json'), '')),
              'ingestion_integrity_pass':self.ingestion_result.get('integrity_pass') if self.ingestion_result else None,
              'ingestion_vaccinations_acknowledged':self.ingestion_result['vaccination']['acknowledged_records'] if self.ingestion_result else None,
              'ingestion_sensors_acknowledged':self.ingestion_result['sensor']['acknowledged_records'] if self.ingestion_result else None,
              'ingestion_error':self.ingestion_error,
              'monitoring_and_resources':e1.monitoring_summary(self.dir),
              'method_notes':['200 virtual user sessions were kept active for the prescribed 600s; think time prevents all 200 HTTP requests from being in flight continuously.',
                 '70% hot national HTML dashboard reads, 30% real authenticated facility-level synthetic aggregation (no per-child data).',
                 'No Redis/application dashboard cache was added; hot describes repeated dashboard access, not proven cache hits.',
                 'Facility query uses COUNT on existing vaccinations; its observed performance is part of this test, not an assumed optimised read model.',
                 'Client GET response latency is not DB commit latency; the parallel ingestion report contains separate sent/ACK/DB reconciliation.',
                 'The gateway load-balances two API replicas on a single laptop; it is not multi-host fault tolerance.',
                 'Request records contain no API token. Original E1/E2 evidence is not overwritten.',
                 'If ingestion integrity fails within bounded drain, investigate post-drain before concluding loss.']}
        passed=bool(self.ingestion_result and self.ingestion_result.get('integrity_pass')
                   and report['hot_dashboard']['http_errors_or_invalid']==0
                   and report['facility_summary']['http_errors_or_invalid']==0
                   and len(hot)>0 and len(fac)>0)
        report['all_integrity_and_http_200_checks_passed']=passed
        e1.write_json(self.dir/'result.json',report)
        print(f"E3 READ RESULTS: {len(data)} GETs, 200/valid={report['all_requests']['http_200_and_valid']}, "
              f"hot share={mix}%, HTTP p95={report['all_requests']['latency_ms']['p95']}ms, "
              f"peak in-flight={max_inflight}",flush=True)
        print(f"INGESTION: accepted vaccinations={report['ingestion_vaccinations_acknowledged']} "
              f"sensor={report['ingestion_sensors_acknowledged']} integrity={report['ingestion_integrity_pass']}",flush=True)
        print('SAVED:', self.dir/'result.json',flush=True)
        return passed

    def run(self):
        self.preflight()
        self.started_utc=e1.utc()
        self.start=time.monotonic()+2
        self.end=self.start+self.duration
        e1.write_json(self.dir/'configuration.json',{'mode':self.args.mode,'run_id':self.run_id,'duration_seconds':self.duration,
                      'virtual_users':self.vus,'hot_clients':self.n_hot,'facility_clients':self.n_facility,'k':self.args.k,
                      'url':self.args.url,'think_seconds':self.think,'created_utc':self.started_utc})
        print(f'E3 {self.args.mode}: {self.vus} virtual clients ({self.n_hot} hot, {self.n_facility} facility), '
              f'{self.duration}s; simultaneous ingestion target: {round((6 if self.args.mode=="quick" else 611/self.args.k)*self.duration)} vaccinations, '
              f'{round((1 if self.args.mode=="quick" else 53/self.args.k)*self.duration)} sensors', flush=True)
        ing=threading.Thread(target=self.background_ingestion, name='e3-ingestion',daemon=False)
        mon=threading.Thread(target=self.monitor, name='e3-monitor',daemon=False)
        ing.start(); mon.start()
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=self.vus,thread_name_prefix='e3-vu') as pool:
            futures=[pool.submit(self.user,uid) for uid in range(self.vus)]
            for f in futures:
                f.result()
        # The measurement window ends independently of any bounded ingestion drain.
        self.end_monitor.set(); mon.join(timeout=25)
        ing.join()
        return self.finalize()


def main():
    p=argparse.ArgumentParser(description='NIDH E3 dashboard 200 concurrent virtual readers and simultaneous ingestion')
    p.add_argument('--mode',choices=('quick','e3'),default='quick')
    p.add_argument('--url',default='http://127.0.0.1:8080')
    p.add_argument('--k',type=int,choices=(20,),default=20)
    p.add_argument('--think-seconds',type=float,default=10.0,help='Average seconds between each VU starting a read; 10 is default')
    p.add_argument('--timeout',type=float,default=15.0)
    p.add_argument('--drain-seconds',type=int,default=180)
    a=p.parse_args()
    if a.think_seconds<=0 or a.timeout<=0 or not 0<=a.drain_seconds<=1200:
        p.error('Invalid timings')
    a.url=a.url.rstrip('/')
    ok=E3(a).run()
    return 0 if ok else 2

if __name__=='__main__':
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print('INTERRUPTED: preserve partial evidence. Do not claim this as a completed E3 test.',file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print(f'E3 failed: {type(exc).__name__}: {exc}',file=sys.stderr)
        sys.exit(1)
