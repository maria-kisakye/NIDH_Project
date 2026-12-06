"""NIDH Milestone 4 E1: reproducible synthetic vaccination + sensor baselines.

Only stdlib + Docker CLI. Never modifies existing application, Compose configuration,
credentials or database volumes. Reports actual observations, not target=observed.
"""
from __future__ import annotations
import argparse
import collections
import json
import math
import os
from pathlib import Path
import random
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / 'evidence' / 'm4' / 'e1'
STATE = EVIDENCE / '_child_counter.json'
VACCINES = ('BCG', 'OPV', 'PENTA', 'PCV', 'ROTA', 'IPV', 'MCV')
VAX_RATE = 611.0
SENSOR_RATE = 53.0


def utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def compact(x: object) -> str:
    return json.dumps(x, ensure_ascii=False, separators=(',', ':'))


def write_json(path: Path, x: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(x, indent=2, ensure_ascii=False) + '\n', encoding='utf8')
    os.replace(temp, path)


def log_rows(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf8') as f:
        for row in rows:
            f.write(compact(row) + '\n')
        f.flush()


def allocate_children(count: int) -> int:
    """Durably reserve child identities from exactly one million synthetic IDs.

    Uses a separate high-numeric pool, avoiding IDs used by earlier smoke generators.
    Run one E1 process at a time; do not launch two concurrent E1 test controllers.
    """
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    state = json.loads(STATE.read_text(encoding='utf8')) if STATE.exists() else {'next': 0}
    first = int(state['next'])
    if first + count > 1_000_000:
        raise RuntimeError('The 1,000,000-child synthetic pool is exhausted. Review saved evidence before continuing.')
    write_json(STATE, {'next': first + count, 'updated_utc': utc(), 'note': 'Preserve this file to avoid child-ID reuse'})
    return first


def make_vax(ordinal: int, facility_count: int, run_id: str, when: datetime, idx: int) -> dict:
    facility = (idx % facility_count) + 1
    # 20% hot district; remaining 80% spread across other 149 districts.
    district_num = 1 if idx % 5 == 0 else 2 + ((idx // 5) % 149)
    item = {
        'record_id': 'SYN-' + str(uuid.uuid4()),
        'child_id': f'SYN-{9_000_000_000 + ordinal:010d}',
        'facility_id': f'SYN-F{facility:04d}',
        'district': f'SYN-D{district_num:03d}',
        'vaccine_code': VACCINES[idx % len(VACCINES)],
        'dose_no': 1 + ((idx // len(VACCINES)) % 3),
        'batch_no': f'SYN-E1-{run_id[-7:]}-{idx // 20:06d}',
        'device_id': f'SYN-DEV-{facility:04d}',
        'administered_at': when.isoformat(timespec='seconds'),
        'device_ts': (when + timedelta(seconds=((idx * 17) % 181) - 90)).isoformat(timespec='seconds'),
        'padding': '',
    }
    size = len(compact(item).encode('utf8'))
    if size > 1024:
        raise ValueError('Vaccination base record exceeds 1024 bytes')
    item['padding'] = 'x' * (1024 - size)
    if len(compact(item).encode('utf8')) != 1024:
        raise AssertionError('Vaccination record size not 1024 bytes')
    return item


def make_sensor(idx: int, count_sensors: int, epoch: datetime) -> dict:
    sensor = (idx % count_sensors) + 1
    cycle = idx // count_sensors
    return {
        'reading_id': 'SYN-SR-' + str(uuid.uuid4()),
        'sensor_id': f'SYN-SENSOR-{sensor:04d}',
        'facility_id': f'SYN-F{sensor:04d}',
        # Every sensor produces one timestamp per simulated minute.
        'ts': (epoch + timedelta(minutes=cycle)).isoformat(timespec='milliseconds'),
        'temp_c': 11.4 if idx % 97 == 0 else (-1.2 if idx % 113 == 0 else round(4.2 + (idx % 9) * 0.23, 2)),
    }


def http(url: str, method: str = 'GET', data: object = None, key: str = '', timeout: float = 12.0):
    headers = {'Accept': 'application/json'}
    payload = None
    if data is not None:
        payload = compact(data).encode('utf8')
        headers['Content-Type'] = 'application/json'
    if key:
        headers['Idempotency-Key'] = key
    started = time.perf_counter()
    try:
        with urlopen(Request(url, data=payload, headers=headers, method=method), timeout=timeout) as resp:
            status = resp.status
            body = resp.read()
    except HTTPError as exc:
        status = exc.code
        body = exc.read()
    except (URLError, OSError, TimeoutError) as exc:
        return None, None, round(1000 * (time.perf_counter() - started), 3), f'{type(exc).__name__}: {exc}'
    latency = round(1000 * (time.perf_counter() - started), 3)
    try:
        result = json.loads(body)
    except Exception:
        result = {'raw': body[:400].decode('utf8', 'replace')}
    return status, result, latency, None


def percentile(xs: list[float], p: float):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[max(0, min(len(xs) - 1, math.ceil(len(xs) * p) - 1))], 3)


def distribution(xs: list[float]) -> dict:
    return {'samples': len(xs), 'p50': percentile(xs, 0.50), 'p95': percentile(xs, 0.95), 'p99': percentile(xs, 0.99)}


def compose_sql(sql: str, timeout: int = 45) -> str:
    # Uses only existing YugabyteDB Compose files and exec; makes no DB changes.
    cmd = [
        'docker', 'compose', '-f', 'compose.yaml', '-f', 'compose.yugabyte.yaml',
        'exec', '-T', 'yb1', 'bin/ysqlsh', '-h', 'yb1', '-U', 'yugabyte', '-d', 'yugabyte', '-t', '-A',
        '-c', sql,
    ]
    proc = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, timeout=timeout)
    if proc.returncode:
        raise RuntimeError(f'YugabyteDB read-only query failed: {proc.stderr.strip()[:600]}')
    return proc.stdout.strip()


def db_batch_count(prefix: str) -> tuple[int, int, int, int]:
    # Batch keys are generated from letters/digits/hyphens only; no SQL injection surface.
    sql = (
        'SELECT COUNT(*), '
        "COUNT(*) FILTER (WHERE status='COMPLETED'), "
        'COALESCE(SUM(expected_records),0), '
        "COALESCE((SELECT COUNT(*) FROM batch_outcomes WHERE batch_key LIKE '" + prefix + "%'),0) "
        "FROM batch_ledger WHERE batch_key LIKE '" + prefix + "%';"
    )
    lines = [x for x in compose_sql(sql).splitlines() if x.strip()]
    last = lines[-1].strip()
    parts = last.split('|')
    if len(parts) != 4:
        raise RuntimeError('Unexpected database summary: ' + last[:250])
    return tuple(int(x.strip()) for x in parts)


def db_sensor_count(prefix: str) -> tuple[int, int, int, int]:
    sql = (
        'SELECT COUNT(*), '
        "COUNT(*) FILTER (WHERE status='COMPLETED'), "
        'COALESCE(SUM(expected_records),0), '
        "COALESCE((SELECT COUNT(*) FROM sensor_batch_outcomes WHERE batch_key LIKE '" + prefix + "%'),0) "
        "FROM sensor_batch_ledger WHERE batch_key LIKE '" + prefix + "%';"
    )
    last = [x for x in compose_sql(sql).splitlines() if x.strip()][-1]
    parts = last.split('|')
    if len(parts) != 4:
        raise RuntimeError('Unexpected sensor database summary: ' + last[:250])
    return tuple(int(x.strip()) for x in parts)


def stored_ids(prefix: str) -> set[str]:
    sql = (
        'SELECT v.record_id FROM vaccinations v JOIN batch_outcomes o ON o.record_id=v.record_id '
        "WHERE o.batch_key LIKE '" + prefix + "%';"
    )
    content = compose_sql(sql, timeout=180)
    return set(x.strip() for x in content.splitlines() if x.strip() and x.strip().startswith('SYN-'))


def sensor_stored_ids(prefix: str) -> set[str]:
    sql = (
        'SELECT s.reading_id FROM sensor_readings s '
        'JOIN sensor_batch_outcomes o ON o.reading_id=s.reading_id '
        "WHERE o.batch_key LIKE '" + prefix + "%';"
    )
    content = compose_sql(sql, timeout=180)
    return set(x.strip() for x in content.splitlines() if x.strip() and x.strip().startswith('SYN-'))


def outcome_counts(table: str, prefix: str) -> dict[str, int]:
    if table not in ('batch_outcomes', 'sensor_batch_outcomes'):
        raise ValueError('Invalid outcome table')
    sql = "SELECT outcome,COUNT(*) FROM " + table + " WHERE batch_key LIKE '" + prefix + "%' GROUP BY outcome;"
    content = compose_sql(sql)
    result = {}
    for line in content.splitlines():
        if '|' in line:
            key,value=line.strip().split('|',1)
            result[key]=int(value)
    return result


def logical_duplicates(prefix: str) -> list[str]:
    sql = (
        'SELECT v.child_id || \':\' || v.vaccine_code || \':\' || v.dose_no '
        'FROM vaccinations v JOIN batch_outcomes o ON o.record_id=v.record_id '
        "WHERE o.batch_key LIKE '" + prefix + "%';"
    )
    content = compose_sql(sql, timeout=180)
    keys = [x.strip() for x in content.splitlines() if x.strip().startswith('SYN-')]
    return [key for key, n in collections.Counter(keys).items() if n > 1]


def monitoring_summary(directory: Path) -> dict:
    """Summarise, but retain raw time series as evidence."""
    queue_max = {}
    observed_http_metrics = 0
    monitoring_failures = 0
    mon = directory/'monitoring.jsonl'
    if mon.exists():
        for line in mon.open(encoding='utf8'):
            try: row = json.loads(line)
            except json.JSONDecodeError: continue
            if row.get('status') != 200 or not isinstance(row.get('data'), dict):
                monitoring_failures += 1
                continue
            observed_http_metrics += 1
            for name, data in (row['data'].get('queue_lag_proxy') or {}).items():
                if not isinstance(data, dict): continue
                snap = queue_max.setdefault(name, {'peak_ready_messages':0,'peak_unacknowledged_messages':0})
                snap['peak_ready_messages'] = max(snap['peak_ready_messages'], int(data.get('ready_messages') or 0))
                snap['peak_unacknowledged_messages'] = max(snap['peak_unacknowledged_messages'], int(data.get('unacknowledged_messages') or 0))
    containers = {}
    res = directory/'docker_resources.jsonl'
    def mib(value):
        try:
            first = value.split('/')[0].strip()
            import re
            m=re.fullmatch(r'([0-9.]+)(B|KiB|MiB|GiB|TiB|kB|MB|GB)',first)
            if not m: return None
            factor={'B': 1/1048576,'KiB':1/1024,'MiB':1,'GiB':1024,'TiB':1048576,'kB':1/1024,'MB':1,'GB':1024}[m.group(2)]
            return float(m.group(1))*factor
        except (ValueError, TypeError, KeyError, IndexError): return None
    if res.exists():
        for line in res.open(encoding='utf8'):
            try: row=json.loads(line)
            except json.JSONDecodeError: continue
            for c in row.get('containers') or []:
                name = c.get('Name')
                if not name: continue
                cpu = c.get('CPUPerc','0').replace('%','')
                try: cpu = float(cpu)
                except (ValueError,TypeError): cpu = None
                memory = mib(c.get('MemUsage') or '')
                d=containers.setdefault(name, {'samples':0, 'peak_cpu_percent':0,'peak_memory_mib':0, 'sum_cpu_percent':0})
                d['samples']+=1
                if cpu is not None:
                    d['sum_cpu_percent']+=cpu
                    d['peak_cpu_percent']=max(d['peak_cpu_percent'],cpu)
                if memory is not None:
                    d['peak_memory_mib']=max(d['peak_memory_mib'],memory)
        for name,d in containers.items():
            d['average_observed_cpu_percent']=round(d.pop('sum_cpu_percent')/d['samples'],2) if d['samples'] else None
            d['peak_cpu_percent']=round(d['peak_cpu_percent'],2)
            d['peak_memory_mib']=round(d['peak_memory_mib'],2)
    return {'queue_lag_proxy_peak':queue_max, 'monitoring_successful_samples':observed_http_metrics,
            'monitoring_failed_samples':monitoring_failures,'container_resources':containers,
            'resource_note':'Docker CPU percentage can exceed 100% for a multithreaded process; peaks are point samples.'}


class Runner:
    def __init__(self, args, run_number: int, seconds: int, vax_rate: float, sensor_rate: float):
        self.args = args
        self.seconds = seconds
        self.vax_rate = vax_rate
        self.sensor_rate = sensor_rate
        self.run_number = run_number
        self.run_id = 'SYN-M4-E1-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:6]
        self.vprefix = self.run_id + '-V-'
        self.sprefix = self.run_id + '-S-'
        self.dir = EVIDENCE / self.run_id
        self.dir.mkdir(parents=True, exist_ok=False)
        self.vcount = round(vax_rate * seconds)
        self.scount = round(sensor_rate * seconds)
        self.child_start = allocate_children(self.vcount)
        self.facility_count = 3200 // args.k
        self.sensor_count = 3200 // args.k
        self.sensor_epoch = datetime.now(timezone.utc) + timedelta(milliseconds=random.randint(1,999))
        self.vax_now = datetime.now(timezone.utc)
        self.lock = threading.Lock()
        self.metrics = {stream: {'success_batches':0,'failed_batches':0,'accepted_records':0,'attempts':0,'sent_records':0,'attempt_latencies_ms':[], 'error_statuses': collections.Counter(), 'first_request':None, 'last_request':None} for stream in ('vax','sensor')}
        self.errors = []
        self.stop = threading.Event()
        self.start = time.monotonic() + 1.0
        self.end = self.start + seconds
        self.produced_batches = {'vax':0,'sensor':0}

    def _note(self, stream: str, updates: dict):
        with self.lock:
            s=self.metrics[stream]
            for key,value in updates.items():
                if key=='latency': s['attempt_latencies_ms'].append(value)
                elif key=='error': s['error_statuses'][value] += 1
                elif key=='first_request' and s['first_request'] is None: s[key]=value
                elif key in ('last_request',): s[key]=value
                else: s[key]+=value

    def producer(self, stream: str):
        vaccine = stream == 'vax'
        total = self.vcount if vaccine else self.scount
        rate = self.vax_rate if vaccine else self.sensor_rate
        size = self.args.vax_batch if vaccine else self.args.sensor_batch
        seq=0
        try:
            while seq < total:
                scheduled = self.start + seq / rate
                remaining = scheduled - time.monotonic()
                if remaining > 0: time.sleep(remaining)
                if time.monotonic() > self.end + self.args.allowed_overrun:
                    self.errors.append(f'{stream}: exceeded experiment window by more than {self.args.allowed_overrun}s; unsent records remain')
                    break
                n = min(size, total - seq)
                key = (self.vprefix if vaccine else self.sprefix) + f'{seq // size:06d}'
                if vaccine:
                    records=[make_vax(self.child_start+seq+i,self.facility_count,self.run_id,self.vax_now,seq+i) for i in range(n)]
                    route='/batches'; body={'records': records}; items=records; idname='record_id'
                else:
                    records=[make_sensor(seq+i,self.sensor_count,self.sensor_epoch) for i in range(n)]
                    route='/sensors/batches'; body={'readings': records}; items=records; idname='reading_id'
                ids=[r[idname] for r in items]
                attempt_id=uuid.uuid4().hex
                self.produced_batches[stream]+=1
                timestamp=utc()
                self._note(stream, {'sent_records':n})
                # Append sent IDs BEFORE network attempt, per Annex C.
                log_rows(self.dir / f'{stream}_sent.jsonl', [dict(attempt_id=attempt_id, run_id=self.run_id,batch_key=key,sent_at=timestamp,record_id=i) for i in ids])
                result_code=None
                for attempt in range(self.args.retries+1):
                    status, response, duration, error=http(self.args.url+route,'POST',body,key,self.args.timeout)
                    self._note(stream, {'attempts':1,'latency':duration,'last_request':utc(),'first_request':timestamp})
                    log_rows(self.dir / f'{stream}_requests.jsonl',[dict(attempt_id=attempt_id,run_id=self.run_id,batch_key=key,attempt=attempt+1,http_status=status,error=error,response_ms=duration,at=utc(),count=n)])
                    if status == 202:
                        result_code=202
                        self._note(stream, {'accepted_records':n,'success_batches':1})
                        log_rows(self.dir / f'{stream}_ack.jsonl',[dict(attempt_id=attempt_id,run_id=self.run_id,batch_key=key,ack_at=utc(),record_id=i,http=202) for i in ids])
                        break
                    self._note(stream, {'error':str(status) if status is not None else 'network'})
                    if attempt<self.args.retries:
                        # Retry SAME key and records; a lost ack can produce this case.
                        log_rows(self.dir / f'{stream}_sent.jsonl',[dict(attempt_id=attempt_id,run_id=self.run_id,batch_key=key,sent_at=utc(),record_id=i,retry=True) for i in ids])
                        time.sleep(min(2.5, .25 * (2**attempt)) + random.uniform(0,.1))
                if result_code != 202:
                    self._note(stream, {'failed_batches':1})
                seq+=n
        except Exception as exc:
            self.errors.append(f'{stream} producer crashed: {type(exc).__name__}: {exc}')

    def monitor(self):
        seq=0
        while not self.stop.is_set():
            stamp=utc()
            status, body, latency, error = http(self.args.url+'/system/observability', timeout=6)
            log_rows(self.dir/'monitoring.jsonl',[dict(at=stamp,kind='observability',status=status,latency_ms=latency,error=error,data=body)])
            if seq % self.args.docker_sample_every == 0:
                try:
                    proc=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}'],cwd=ROOT,text=True,capture_output=True,timeout=18)
                    parsed=[]
                    if proc.returncode==0:
                        for line in proc.stdout.splitlines():
                            try:
                                obj=json.loads(line)
                                parsed.append({k:obj.get(k) for k in ('Name','CPUPerc','MemUsage','MemPerc','PIDs')})
                            except json.JSONDecodeError:
                                pass
                    log_rows(self.dir/'docker_resources.jsonl',[dict(at=stamp,returncode=proc.returncode,containers=parsed,error=proc.stderr[-400:] if proc.returncode else None)])
                except Exception as exc:
                    log_rows(self.dir/'docker_resources.jsonl',[dict(at=stamp,error=str(exc))])
            seq+=1
            self.stop.wait(self.args.sample_seconds)

    def finalize(self) -> dict:
        # Drain queue before final reconciliation; never report completed prematurely.
        drain_start=time.monotonic()
        vdb=sdb=None
        while True:
            try:
                vdb=db_batch_count(self.vprefix)
                sdb=db_sensor_count(self.sprefix)
                if vdb[0]>=self.produced_batches['vax'] and sdb[0]>=self.produced_batches['sensor'] and vdb[0]==vdb[1] and sdb[0]==sdb[1] and vdb[2]==vdb[3] and sdb[2]==sdb[3]:
                    break
            except Exception as exc:
                self.errors.append('DB drain query error: '+str(exc))
            if time.monotonic()-drain_start >= self.args.drain_seconds:
                break
            time.sleep(4)
        elapsed_drain=round(time.monotonic()-drain_start,2)
        missing=[]; phantom=[]; duplicates=[]; db_error=None; ack_ids=set(); sent_ids=set(); stored=set()
        sensor_missing=[]; sensor_phantom=[]; sensor_stored=set(); sensor_sent=set(); sensor_ack=set()
        vax_outcomes={}; sensor_outcomes={}
        try:
            def ids_in(path):
                result=set()
                if path.exists():
                    for line in path.open(encoding='utf8'):
                        result.add(json.loads(line)['record_id'])
                return result
            sent_ids=ids_in(self.dir/'vax_sent.jsonl')
            ack_ids=ids_in(self.dir/'vax_ack.jsonl')
            stored=stored_ids(self.vprefix)
            missing=sorted(ack_ids-stored)
            phantom=sorted(stored-sent_ids)
            duplicates=logical_duplicates(self.vprefix)
            sensor_sent=ids_in(self.dir/'sensor_sent.jsonl')
            sensor_ack=ids_in(self.dir/'sensor_ack.jsonl')
            sensor_stored=sensor_stored_ids(self.sprefix)
            sensor_missing=sorted(sensor_ack-sensor_stored)
            sensor_phantom=sorted(sensor_stored-sensor_sent)
            vax_outcomes=outcome_counts('batch_outcomes',self.vprefix)
            sensor_outcomes=outcome_counts('sensor_batch_outcomes',self.sprefix)
        except Exception as exc:
            db_error=str(exc)
            self.errors.append('Reconciliation error: '+db_error)
        def stat(stream):
            snap=self.metrics[stream]
            return {
                'target_records':self.vcount if stream=='vax' else self.scount,
                'batch_submissions':self.produced_batches[stream],
                'accepted_batches':snap['success_batches'],
                'failed_batches':snap['failed_batches'],
                'records_generated_for_submission':snap['sent_records'],
                'acknowledged_records':snap['accepted_records'],
                'http_attempts':snap['attempts'],
                'http_error_count':sum(snap['error_statuses'].values()),
                'http_attempt_error_rate_percent':round(100*sum(snap['error_statuses'].values())/snap['attempts'],3) if snap['attempts'] else None,
                'http_error_statuses':dict(snap['error_statuses']),
                'acknowledged_records_per_experiment_second':round(snap['accepted_records']/self.seconds,3),
                'request_latency_ms': distribution(snap['attempt_latencies_ms']),
                'first_request_utc':snap['first_request'], 'last_request_utc':snap['last_request']
            }
        report={
            'run_id':self.run_id,'experiment':'E1' if self.seconds==600 else 'QUICK - NOT an E1 exam run',
            'label':'MEASURED unless named target','scale_divisor':self.args.k,
            'hardware_note':'Collect actual CPU/RAM specification separately; docker_resources.jsonl contains observed use',
            'run_started_utc':self.started_wall,'experiment_seconds':self.seconds,
            'configured_targets': {'vaccinations_per_second':self.vax_rate, 'sensor_readings_per_second':self.sensor_rate, 'facilities':self.facility_count,'sensors':self.sensor_count,'hot_district_share':0.2},
            'vaccination':stat('vax'), 'sensor':stat('sensor'),
            'database_batches': {'vaccination':{'total':vdb[0], 'completed':vdb[1], 'expected_records':vdb[2], 'accounted_records':vdb[3]} if vdb else None,
                                 'sensor':{'total':sdb[0], 'completed':sdb[1], 'expected_records':sdb[2], 'accounted_records':sdb[3]} if sdb else None},
            'annex_c_reconciliation':{
                    'unique_sent_ids':len(sent_ids),'unique_acknowledged_ids':len(ack_ids),'unique_stored_ids':len(stored),
                    'lost_acknowledged_count':len(missing),'phantom_count':len(phantom),'logical_duplicate_count':len(duplicates),
                    'sample_lost_ack_ids':missing[:5],'sample_phantom_ids':phantom[:5],'sample_duplicate_keys':duplicates[:5],
                    'sensor_unique_sent_ids':len(sensor_sent),'sensor_unique_acknowledged_ids':len(sensor_ack),
                    'sensor_unique_stored_ids':len(sensor_stored),'sensor_lost_acknowledged_count':len(sensor_missing),
                    'sensor_phantom_count':len(sensor_phantom),
                    'vaccination_outcomes':vax_outcomes,'sensor_outcomes':sensor_outcomes,
                    'error':db_error},
            'queue_drain_seconds':elapsed_drain,'test_errors':self.errors,
            'monitoring_and_resources':monitoring_summary(self.dir),
            'method_notes':[
                'Client-side HTTP latency measures POST acknowledgement, not individual DB-commit latency.',
                'Queue-lag proxy is ready/unacknowledged RabbitMQ message depth; not message age.',
                'Sensor stream has an independent queue and worker; sensor end-to-end time not estimated here.',
                'Throughput denominator is prescribed experiment duration; check records_generated versus targets.',
                'All original child IDs are in a separate wholly synthetic one-million-identity pool.',
                'Unacknowledged but stored records are permissible under Annex C. No claims of fault tolerance from E1.'
            ]
        }
        pass_basic = bool(vdb and sdb and not self.errors and vdb[0]==vdb[1]==self.produced_batches['vax'] and sdb[0]==sdb[1]==self.produced_batches['sensor'] and vdb[2]==vdb[3] and sdb[2]==sdb[3] and not missing and not phantom and not duplicates and not db_error
            and not sensor_missing and not sensor_phantom
            and len(ack_ids)==self.vcount and len(sensor_ack)==self.scount
            and len(stored)==self.vcount and len(sensor_stored)==self.scount
            and vax_outcomes.get('stored')==self.vcount and sensor_outcomes.get('stored')==self.scount
            and self.metrics['vax']['accepted_records']==self.vcount and self.metrics['sensor']['accepted_records']==self.scount)
        report['integrity_pass'] = pass_basic
        write_json(self.dir/'result.json',report)
        return report

    def run(self) -> dict:
        self.started_wall=utc()
        config={'run_id':self.run_id,'seconds':self.seconds,'k':self.args.k,'vax_rate':self.vax_rate,'sensor_rate':self.sensor_rate,
                'vax_target':self.vcount,'sensor_target':self.scount,'url':self.args.url,'vax_batch':self.args.vax_batch,'sensor_batch':self.args.sensor_batch,
                'retries':self.args.retries, 'sample_seconds':self.args.sample_seconds,'created_utc':self.started_wall}
        write_json(self.dir/'configuration.json',config)
        print(f'RUN {self.run_number}: {self.run_id}  {self.seconds}s; targets {self.vcount} vaccinations, {self.scount} sensor readings',flush=True)
        threads=[threading.Thread(target=self.producer,args=(stream,),daemon=False) for stream in ('vax','sensor')]
        watcher=threading.Thread(target=self.monitor,daemon=False)
        watcher.start()
        for thread in threads: thread.start()
        for thread in threads: thread.join()
        generation_finished=time.monotonic()
        remaining=self.end-time.monotonic()
        if remaining>0: time.sleep(remaining)
        self.stop.set()
        watcher.join(timeout=22)
        result=self.finalize()
        result['actual_generation_window_seconds']=round(generation_finished-self.start,3)
        result['ended_utc']=utc()
        write_json(self.dir/'result.json',result)
        print(f"RESULT: vaccination accepted={result['vaccination']['acknowledged_records']}/{self.vcount}, "
              f"sensor accepted={result['sensor']['acknowledged_records']}/{self.scount}, "
              f"client p95={result['vaccination']['request_latency_ms']['p95']}ms, "
              f"integrity={result['integrity_pass']}  evidence={self.dir}",flush=True)
        return result


def check_gateway(base: str):
    for path in ('/health','/sensors/stats','/system/observability'):
        code, body, elapsed, error=http(base+path,timeout=10)
        if code!=200:
            raise RuntimeError(f'Preflight {path}: HTTP={code} error={error} body={str(body)[:200]}')
    # DB preflight; read-only.
    if compose_sql('SELECT 1;').strip()!='1':
        raise RuntimeError('YugabyteDB YSQL preflight did not return 1')
    print('Preflight PASS: gateway, sensor endpoint, observability and YSQL reachable',flush=True)


def main():
    p=argparse.ArgumentParser(description='NIDH Annex A E1 measured baseline, stdlib only')
    p.add_argument('--mode',choices=('quick','e1-one','e1-all'),default='quick')
    p.add_argument('--url',default='http://127.0.0.1:8080')
    p.add_argument('--k',type=int,choices=(20,10,5,2,1),default=20)
    p.add_argument('--vax-batch',type=int,default=20)
    p.add_argument('--sensor-batch',type=int,default=8)
    p.add_argument('--timeout',type=float,default=15.0)
    p.add_argument('--retries',type=int,default=1)
    p.add_argument('--sample-seconds',type=float,default=12)
    p.add_argument('--docker-sample-every',type=int,default=2)
    p.add_argument('--drain-seconds',type=int,default=120)
    p.add_argument('--allowed-overrun',type=int,default=12)
    a=p.parse_args()
    if a.vax_batch<1 or a.vax_batch>500 or a.sensor_batch<1 or a.sensor_batch>500 or a.docker_sample_every<1 or a.sample_seconds<=0 or a.retries<0:
        p.error('Invalid batch size, sample interval or retry count')
    a.url=a.url.rstrip('/')
    check_gateway(a.url)
    settings={'quick':(20,1),'e1-one':(600,1),'e1-all':(600,3)}
    seconds,runs=settings[a.mode]
    vax_rate=VAX_RATE/a.k if a.mode!='quick' else 6.0
    sensor_rate=SENSOR_RATE/a.k if a.mode!='quick' else 1.0
    results=[]
    for i in range(1,runs+1):
        result=Runner(a,i,seconds,vax_rate,sensor_rate).run()
        results.append(result)
        if not result['integrity_pass']:
            print('WARNING: reconciliation or batch completion incomplete. Review saved evidence before next run.',file=sys.stderr)
            if a.mode=='e1-all':
                break
        if i<runs:
            print('Between-run cool-down: 15 seconds',flush=True)
            time.sleep(15)
    if a.mode=='e1-all':
        summary={'experiment':'E1 THREE REQUIRED RUNS','scale_divisor':a.k,'runs':[{ 'run_id':r['run_id'],
            'vaccinations_per_s':r['vaccination']['acknowledged_records_per_experiment_second'],
            'sensors_per_s':r['sensor']['acknowledged_records_per_experiment_second'],
            'vaccination_http_p95_ms':r['vaccination']['request_latency_ms']['p95'],
            'vaccination_http_error_count':r['vaccination']['http_error_count'],
            'integrity_pass':r['integrity_pass']} for r in results],
            'all_three_completed':len(results)==3,'created_utc':utc()}
        def spread(field):
            xs=[r[field] for r in summary['runs'] if r[field] is not None]
            if not xs: return None
            return {'min':round(min(xs),3),'max':round(max(xs),3),
                    'mean':round(sum(xs)/len(xs),3),'range':round(max(xs)-min(xs),3),
                    'runs':len(xs)}
        summary['spread']={
            'vaccination_acknowledged_records_per_s':spread('vaccinations_per_s'),
            'sensor_acknowledged_readings_per_s':spread('sensors_per_s'),
            'vaccination_request_p95_ms':spread('vaccination_http_p95_ms'),
            'vaccination_http_error_count':spread('vaccination_http_error_count'),
        }
        write_json(EVIDENCE/'e1_three_run_summary.json',summary)
        print('SAVED THREE-RUN SUMMARY:',EVIDENCE/'e1_three_run_summary.json')
    return 0 if len(results)==runs and all(x['integrity_pass'] for x in results) else 2


if __name__=='__main__':
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print('INTERRUPTED: preserve run evidence; do not claim incomplete test as E1.',file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print(f'FAILED: {type(exc).__name__}: {exc}',file=sys.stderr)
        sys.exit(1)
