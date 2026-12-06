"""NIDH M4 E5 - sequential rolling restarts under 10-minute synthetic load.

Controlled local Docker testing only. The opt-in --confirm-disruption flag is required.
Restarts the two FastAPI replicas and three vaccination workers ONE AT A TIME,
checks the restarted container before moving on, and attempts recovery in finally.
Never removes containers, volumes or evidence; relies on the installed E1 runner.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
from pathlib import Path
import json
import subprocess
import sys
import threading
import time
import uuid

try:
    import run_m4_e1 as e1
except ImportError as exc:
    raise SystemExit('Install E1 runner first at scripts/run_m4_e1.py') from exc

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_ROOT = ROOT / 'evidence' / 'm4' / 'e5'
CHILD_STATE = ROOT / 'evidence' / 'm4' / 'e1' / '_child_counter.json'
ORDER = [('api2', 'nidh-api2-1'), ('api', 'nidh-api-1'),
         ('worker0', 'nidh-worker0-1'), ('worker1', 'nidh-worker1-1'), ('worker2', 'nidh-worker2-1')]
REQUIRED = [
    'nidh-api-1','nidh-api2-1','nidh-gateway-1',
    'nidh-rabbit1-1','nidh-rabbit2-1','nidh-rabbit3-1',
    'nidh-worker0-1','nidh-worker1-1','nidh-worker2-1','nidh-sensor_worker-1',
    'nidh-yb1-1','nidh-yb2-1','nidh-yb3-1',
]

def cmd(*argv: str, timeout=60) -> dict:
    try:
        p = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        return {'returncode':p.returncode,'stdout':p.stdout[-900:],'stderr':p.stderr[-900:]}
    except Exception as exc:
        return {'returncode':None,'stdout':'','stderr':f'{type(exc).__name__}: {exc}'}

def is_running(name: str) -> bool:
    x = cmd('docker', 'inspect', '--format', '{{.State.Running}}', name)
    return x['returncode'] == 0 and x['stdout'].strip().lower() == 'true'

def health(name: str) -> str:
    x = cmd('docker', 'inspect', '--format', '{{if .State.Health}}{{.State.Health.Status}}{{else}}no-healthcheck{{end}}', name)
    return x['stdout'].strip().lower() if x['returncode'] == 0 else 'inspect-error'

def record(path: Path, action: str, name: str, **extra):
    data = {'utc':e1.utc(), 'action':action, 'container':name, **extra}
    e1.log_rows(path, [data])
    print(f'{data["utc"]} {action} {name}' + (f' rc={extra["result"].get("returncode")}' if 'result' in extra else ''), flush=True)
    return data

def until(target: float):
    while time.monotonic() < target:
        time.sleep(min(0.3, max(0.0, target - time.monotonic())))

def wait_healthy(name: str, url: str, seconds: int) -> tuple[bool, float, list[dict]]:
    start = time.monotonic()
    checks = []
    while time.monotonic() - start < seconds:
        alive = is_running(name)
        state = health(name) if alive else 'not-running'
        # A live worker has no HTTP/health check; running and 3s stable is only a weaker readiness signal.
        if name == 'nidh-api-1':
            code, _, _, err = e1.http('http://127.0.0.1:8000/health', timeout=3)
            ok = alive and code == 200 and state in ('healthy', 'no-healthcheck')
        elif name == 'nidh-api2-1':
            # The second API is only internally exposed, but the Docker image has a health check.
            code, err = None, None
            ok = alive and state == 'healthy'
        else:
            code, err = None, None
            ok = alive and state in ('healthy', 'no-healthcheck')
        checks.append({'at':e1.utc(), 'running':alive, 'health':state, 'api_http':code, 'api_error':err})
        if ok:
            if name.startswith('nidh-worker'):
                time.sleep(3)
                if not is_running(name):
                    time.sleep(2)
                    continue
            return True, round(time.monotonic()-start, 3), checks
        time.sleep(2)
    return False, round(time.monotonic()-start, 3), checks

def phase_metrics(probes: list[dict]) -> dict:
    result={}
    for endpoint in ('health','dashboard','sensors'):
        seq=[p[endpoint] for p in probes]
        successes=sum(x['status']==200 for x in seq)
        result[endpoint]={
            'samples':len(seq), 'http_200':successes,
            'success_percent':round(100*successes/len(seq),2) if seq else None,
            'latency_ms':e1.distribution([x['latency_ms'] for x in seq if x['latency_ms'] is not None]),
            'failure_samples':[{'at':p['utc'],'status':p[endpoint]['status'],'error':p[endpoint]['error']}
                               for p in probes if p[endpoint]['status'] != 200][:8],
        }
    return result

def run_experiment(args) -> int:
    if not args.confirm_disruption:
        raise RuntimeError('Rolling restarts modify container availability. Explicit --confirm-disruption is required.')
    seconds=48 if args.mode=='quick' else 600
    schedule=([('api2','nidh-api2-1',12),('api','nidh-api-1',30)] if args.mode=='quick'
              else [('api2','nidh-api2-1',120), ('api','nidh-api-1',210),
                    ('worker0','nidh-worker0-1',300),('worker1','nidh-worker1-1',390),
                    ('worker2','nidh-worker2-1',480)])
    missing=[name for name in REQUIRED if not is_running(name)]
    if missing:
        raise RuntimeError('Preflight required containers are not running: '+', '.join(missing))
    for _,name,_ in schedule:
        state = health(name)
        if state not in ('healthy','no-healthcheck'):
            raise RuntimeError(f'Preflight {name} not healthy: {state}')
    e1.check_gateway(args.url)
    st, body, _, err=e1.http(args.url+'/system/observability',timeout=12)
    if st != 200 or not isinstance(body,dict):
        raise RuntimeError('Cannot confirm observability queue depth: '+str(err))
    waiting={k:v for k,v in (body.get('queue_lag_proxy') or {}).items()
             if int(v.get('ready_messages') or 0)>0 or int(v.get('unacknowledged_messages') or 0)>0}
    if waiting:
        raise RuntimeError('Queues are not drained before E5: '+str(waiting)[:400])

    runid='SYN-M4-E5-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:6]
    directory=EVIDENCE_ROOT/runid
    directory.mkdir(parents=True,exist_ok=False)
    e1.write_json(directory/'configuration.json', {
        'experiment':'E5 ROLLING RESTART UNDER INGESTION LOAD',
        'run_id':runid,'mode':args.mode,'duration_seconds':seconds,'k':args.k,'url':args.url,
        'schedule':[{'at_seconds':at, 'container':name} for _,name,at in schedule],
        'safety':'Named local Docker containers only; one at a time; auto-recovery attempts; no volume deletion',
        'worker_readiness_limitation':'Worker container running is not proof of resumed consumer operation; verify ingestion and queue depth.',
        'created_utc':e1.utc(),
    })
    print(f'E5 {args.mode.upper()}: {seconds}s, rolling {len(schedule)} replicas/workers, baseline ingestion concurrent',flush=True)
    e1.EVIDENCE=directory/'background_ingestion'
    e1.STATE=CHILD_STATE
    runnerargs=argparse.Namespace(url=args.url,k=args.k,vax_batch=20,sensor_batch=8,retries=2,
        timeout=15.0,sample_seconds=12,docker_sample_every=2,drain_seconds=args.drain_seconds,allowed_overrun=20)
    producer=e1.Runner(runnerargs,run_number=1,seconds=seconds,
        vax_rate=6.0 if args.mode=='quick' else 611/args.k,
        sensor_rate=1.0 if args.mode=='quick' else 53/args.k)
    outcome={'result':None,'error':None}
    def ingest():
        try: outcome['result']=producer.run()
        except BaseException as exc: outcome['error']=type(exc).__name__+': '+str(exc)
    ingest_thread=threading.Thread(target=ingest,daemon=False)
    stop_probe=threading.Event()
    probes=[]
    experiment_start=time.monotonic()
    def sampling():
        while not stop_probe.is_set():
            elapsed=round(time.monotonic()-experiment_start,2)
            sample={'utc':e1.utc(),'elapsed_seconds':elapsed}
            for key,endpoint in (('health','/health'),('dashboard','/dashboard'),('sensors','/sensors/dashboard')):
                code,_,latency,error=e1.http(args.url+endpoint,timeout=args.probe_timeout)
                sample[key]={'status':code,'latency_ms':latency,'error':error}
            probes.append(sample)
            e1.log_rows(directory/'availability_probes.jsonl',[sample])
            stop_probe.wait(2 if args.mode=='quick' else 5)
    probe_thread=threading.Thread(target=sampling,daemon=False)
    events=[]
    all_ready=True
    completed_normally=False
    try:
        ingest_thread.start()
        probe_thread.start()
        for label,container,at in schedule:
            until(experiment_start+at)
            if not is_running(container):
                all_ready=False
                record(directory/'rolling_events.jsonl','unexpectedly_not_running',container)
                break
            print(f'E5 RESTART: {label} ({container})',flush=True)
            res=cmd('docker','restart','--time','5',container,timeout=90)
            entry=record(directory/'rolling_events.jsonl','restart',container,result=res,scheduled_elapsed_seconds=at)
            events.append(entry)
            if res['returncode'] != 0:
                all_ready=False
                print('E5 WARNING: restart command failed. Aborting further restarts.',file=sys.stderr,flush=True)
                break
            ready,waited,checks=wait_healthy(container,args.url,args.readiness_timeout)
            entry=record(directory/'rolling_events.jsonl','readiness',container,ok=ready,seconds_after_restart=waited,checks=checks)
            events.append(entry)
            if not ready:
                all_ready=False
                print('E5 WARNING: service not ready; aborting subsequent restarts.',file=sys.stderr,flush=True)
                break
            print(f'E5 RESTORED: {container} ready after {waited}s',flush=True)
        if all_ready:
            until(experiment_start+seconds)
            completed_normally=True
    finally:
        # Always try to restore every targeted container, including after Ctrl+C / exceptions.
        for _,container,_ in schedule:
            if not is_running(container):
                result=cmd('docker','start',container,timeout=90)
                record(directory/'rolling_events.jsonl','finally_restore',container,result=result)
        stop_probe.set()
        probe_thread.join(timeout=35)
        # A worker may still be writing after the 600s load window; the E1 runner performs
        # its own bounded drain and writes the original sent/ack/stored reconciliation.
        ingest_thread.join(timeout=seconds+args.drain_seconds+240)
        if ingest_thread.is_alive():
            outcome['error']='Background ingestion thread still running beyond safe join window'
        ing=outcome['result']
        v=ing.get('vaccination',{}) if ing else {}
        s=ing.get('sensor',{}) if ing else {}
        state={c:{'running':is_running(c),'health':health(c)} for _,c,_ in schedule}
        report={
            'experiment':'E5 ROLLING RESTART UNDER INGESTION LOAD','run_id':runid,
            'configuration_file':str(directory/'configuration.json'),'duration_seconds':seconds,
            'scheduled_restart_count':len(schedule),'completed_restart_commands':sum(x['action']=='restart' and x['result']['returncode']==0 for x in events),
            'restarts_safely_sequential':True,'all_target_services_ready_after_restarts':all_ready,
            'completed_experiment_window':completed_normally,
            'restart_events':events,'final_container_state':state,
            'availability':phase_metrics(probes),'probe_sample_count':len(probes),
            'ingestion_result_file':str(next((directory/'background_ingestion').glob('*/result.json'),'')),
            'ingestion_integrity_pass':ing.get('integrity_pass') if ing else None,
            'vaccination_target':v.get('target_records'),'vaccination_acknowledged':v.get('acknowledged_records'),
            'vaccination_failed_batches':v.get('failed_batches'),'vaccination_http_error_count':v.get('http_error_count'),
            'vaccination_client_latency_ms':v.get('request_latency_ms'),
            'sensor_target':s.get('target_records'),'sensor_acknowledged':s.get('acknowledged_records'),
            'sensor_failed_batches':s.get('failed_batches'),
            'reconciliation':ing.get('annex_c_reconciliation') if ing else None,
            'background_error':outcome['error'],'method_limitations':[
                'One shared physical Docker host and one logical YugabyteDB zone; not a multi-zone test.',
                'Running worker container is weaker than consumer readiness; ingestion and queue state are separately measured.',
                'Sequential restart does not prove zero downtime; use availability_probes.jsonl.',
                'Request acknowledgement time differs from DB commit time; reconciliation verifies eventual storage.',
                'Synthetic E1 load under E5 is distinct from E1 official repetitions.'
            ]}
        report['pass'] = bool(completed_normally and all_ready and not outcome['error'] and
            len([x for x in events if x['action']=='restart' and x['result']['returncode']==0])==len(schedule)
            and all(x['running'] for x in state.values()) and ing and ing.get('integrity_pass') is True
            and v.get('acknowledged_records')==v.get('target_records')
            and s.get('acknowledged_records')==s.get('target_records'))
        e1.write_json(directory/'e5_summary.json',report)
        print('E5 EVIDENCE:',directory,flush=True)
        print(f'E5 FINAL: rolling_restarts={report["completed_restart_commands"]}/{len(schedule)} '
              f'vaccinations={report["vaccination_acknowledged"]}/{report["vaccination_target"]} '
              f'sensors={report["sensor_acknowledged"]}/{report["sensor_target"]} '
              f'integrity={report["ingestion_integrity_pass"]} pass={report["pass"]}',flush=True)
    return 0 if report['pass'] else 2

def main():
    p=argparse.ArgumentParser(description='E5 rolling restart under load (explicit confirmation required)')
    p.add_argument('--mode',choices=('quick','full'),default='quick')
    p.add_argument('--confirm-disruption',action='store_true')
    p.add_argument('--url',default='http://127.0.0.1:8080')
    p.add_argument('--k',type=int,choices=(20,10,5,2,1),default=20)
    p.add_argument('--readiness-timeout',type=int,default=45)
    p.add_argument('--probe-timeout',type=float,default=4)
    p.add_argument('--drain-seconds',type=int,default=180)
    args=p.parse_args()
    args.url=args.url.rstrip('/')
    if args.readiness_timeout<10 or args.readiness_timeout>120 or args.probe_timeout<1 or args.probe_timeout>10 or args.drain_seconds<20 or args.drain_seconds>900:
        p.error('Invalid timeout settings')
    return run_experiment(args)

if __name__=='__main__':
    try: sys.exit(main())
    except KeyboardInterrupt:
        print('E5 INTERRUPTED: restoration attempted; verify all containers before new tests.',file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print('E5 STOPPED: '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        sys.exit(1)
