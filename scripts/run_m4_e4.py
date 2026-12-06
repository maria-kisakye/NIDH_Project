"""NIDH Milestone 4 E4: controlled, reversible single-container fault tests.

The --confirm-disruption flag is required. Deliberately issues 'docker kill' for
one explicit NIDH container only, then 'docker start' in a finally block.
No deletion, volume removal, database schema change, or reinstallation.
Uses existing E1 synthetic ingestion, monitoring, and Annex C reconciler.
"""
from __future__ import annotations
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

try:
    import run_m4_e1 as e1
except ImportError as exc:
    raise SystemExit('Install E1 runner at scripts/run_m4_e1.py first.') from exc

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_ROOT = ROOT / 'evidence' / 'm4' / 'e4'
CHILD_STATE = ROOT / 'evidence' / 'm4' / 'e1' / '_child_counter.json'
TARGETS = {
    'api2': 'nidh-api2-1',
    'worker0': 'nidh-worker0-1',
    'yb2': 'nidh-yb2-1',
}
REQUIRED = [
    'nidh-api-1','nidh-api2-1','nidh-gateway-1',
    'nidh-rabbit1-1','nidh-rabbit2-1','nidh-rabbit3-1',
    'nidh-worker0-1','nidh-worker1-1','nidh-worker2-1','nidh-sensor_worker-1',
    'nidh-yb1-1','nidh-yb2-1','nidh-yb3-1',
]

def run_command(*args: str, timeout: int = 45) -> dict:
    try:
        result = subprocess.run(args, cwd=ROOT, text=True, capture_output=True, timeout=timeout)
        return {'returncode':result.returncode,'stdout':result.stdout[-1200:], 'stderr':result.stderr[-1200:]}
    except Exception as exc:
        return {'returncode':None,'stdout':'','stderr':type(exc).__name__ + ': ' + str(exc)}

def running(container: str) -> bool:
    result = run_command('docker','inspect','--format','{{.State.Running}}',container)
    return result['returncode'] == 0 and result['stdout'].strip().lower() == 'true'

def json_dump(path: Path, value: object):
    e1.write_json(path,value)

def event(path:Path, action: str, container: str, outcome: dict | None = None):
    record={'at':e1.utc(),'action':action,'container':container}
    if outcome is not None:
        record.update(outcome)
    e1.log_rows(path,[record])
    print(f'{record["at"]} {action}: {container}' + (f' rc={outcome.get("returncode")}' if outcome else ''), flush=True)

def wait_until(moment: float):
    while time.monotonic()<moment:
        time.sleep(min(0.4,max(0,moment-time.monotonic())))

def status_summary(probes: list[dict]):
    results={}
    for phase in ('before','fault','recovery'):
        samples=[x for x in probes if x['phase']==phase]
        result={}
        for endpoint in ('health','dashboard','observability'):
            q=[x[endpoint] for x in samples]
            valid=[x for x in q if x['status']==200]
            result[endpoint]={'samples':len(q),'http_200':len(valid),
                 'success_percent':round(100*len(valid)/len(q),2) if q else None,
                 'latency_ms':e1.distribution([x['latency_ms'] for x in q if x.get('latency_ms') is not None])}
        results[phase]=result
    return results

def run_experiment(args):
    target=TARGETS[args.fault]
    if not args.confirm_disruption:
        raise RuntimeError('Fault tests intentionally stop containers. Rerun with --confirm-disruption to authorize this specific test.')
    pre, dwell, recovery = ((12,8,20) if args.mode=='quick' else (300,60,300))
    total = pre+dwell+recovery
    print(f'E4 {args.mode.upper()}: {args.fault} ({target}); before={pre}s fault={dwell}s recovery={recovery}s; total={total}s',flush=True)
    failed=[c for c in REQUIRED if not running(c)]
    if failed:
        raise RuntimeError('Preflight: required containers not running: '+', '.join(failed)+'. Correct this before intentionally stopping a node.')
    e1.check_gateway(args.url)
    status, state, _, err = e1.http(args.url+'/system/observability',timeout=12)
    if status==200 and isinstance(state,dict):
        queues=state.get('queue_lag_proxy') or {}
        backlog={name:q for name,q in queues.items() if int(q.get('ready_messages') or 0)>0 or int(q.get('unacknowledged_messages') or 0)>0}
        if backlog:
            raise RuntimeError('Preflight: queues are not drained. Inspect /system/observability before fault test. Ready queues: '+str(backlog)[:500])
    runid='SYN-M4-E4-'+args.fault.upper()+'-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:6]
    directory=EVIDENCE_ROOT/runid
    directory.mkdir(parents=True,exist_ok=False)
    schedule={'fault':args.fault,'target_container':target,'mode':args.mode,'before_seconds':pre,'fault_seconds':dwell,
        'recovery_seconds':recovery,'expected_total_seconds':total,'baseline_vaccinations_per_second':6.0 if args.mode=='quick' else 611/args.k,
        'baseline_sensors_per_second':1.0 if args.mode=='quick' else 53/args.k,'scale_divisor':args.k,
        'created_utc':e1.utc(),'limited_to_single_local_docker_host':True,'disruption_confirmed':True}
    json_dump(directory/'configuration.json',schedule)
    e1.EVIDENCE=directory/'background_ingestion'
    e1.STATE=CHILD_STATE
    cfg=argparse.Namespace(url=args.url,k=args.k,vax_batch=20,sensor_batch=8,retries=1,
          timeout=15.0,sample_seconds=12,docker_sample_every=2,drain_seconds=args.drain_seconds,allowed_overrun=20)
    runner=e1.Runner(cfg,run_number=1,seconds=total,
         vax_rate=6.0 if args.mode=='quick' else 611/args.k,
         sensor_rate=1.0 if args.mode=='quick' else 53/args.k)
    outcome={'ingestion':None,'exception':None}
    def background():
        try:
            outcome['ingestion']=runner.run()
        except Exception as exc:
            outcome['exception']=f'{type(exc).__name__}: {exc}'
    background_thread=threading.Thread(target=background,daemon=False)
    samples=[]
    stop_sampling=threading.Event()
    experiment_start=time.monotonic()
    def probe():
        while not stop_sampling.is_set():
            current=time.monotonic()
            elapsed=current-experiment_start
            phase='before' if elapsed<pre else ('fault' if elapsed<pre+dwell else 'recovery')
            sample={'at':e1.utc(),'elapsed_seconds':round(elapsed,2),'phase':phase,'fault_container_running':running(target)}
            for endpoint,url in [('health','/health'),('dashboard','/dashboard'),('observability','/system/observability')]:
                code,_,elapsed_ms,error=e1.http(args.url+url,timeout=args.probe_timeout)
                sample[endpoint]={'status':code,'latency_ms':elapsed_ms,'error':error}
            e1.log_rows(directory/'availability_probes.jsonl',[sample])
            samples.append(sample)
            stop_sampling.wait(2 if args.mode=='quick' else 5)
    probe_thread=threading.Thread(target=probe,daemon=False)
    killed=False
    fault_issued=False
    fault_stopped_at=None
    recovery_started_at=None
    finish_at=None
    try:
        background_thread.start()
        probe_thread.start()
        wait_until(experiment_start+pre)
        print(f'E4 INJECT fault: docker kill {target}',flush=True)
        result=run_command('docker','kill',target,timeout=40)
        event(directory/'fault_events.jsonl','kill',target,result)
        fault_issued=True
        killed=result['returncode']==0
        if not killed:
            raise RuntimeError('Fault injection command failed; no claim of successful fault.')
        fault_stopped_at=e1.utc()
        wait_until(experiment_start+pre+dwell)
        result=run_command('docker','start',target,timeout=90)
        event(directory/'fault_events.jsonl','restore',target,result)
        if result['returncode']!=0:
            raise RuntimeError('Container restart failed. Manual recovery needed; see fault_events.jsonl.')
        recovery_started_at=e1.utc()
        wait_until(experiment_start+total)
    finally:
        # This recovery attempt is unconditional, including Ctrl+C or exceptions.
        if not running(target):
            result=run_command('docker','start',target,timeout=90)
            event(directory/'fault_events.jsonl','finally_restore',target,result)
        finish_at=e1.utc()
        stop_sampling.set()
        probe_thread.join(timeout=args.probe_timeout*4+15)
        background_thread.join(timeout=total+args.drain_seconds+180)
        restore_state=running(target)
        ingest=outcome['ingestion']
        report={'experiment':'E4 SINGLE-FAULT CONTINUITY & RECOVERY','fault_type':args.fault,
          'target':target,'run_id':runid,'configuration':schedule,'fault_injected':killed,
          'fault_issued':fault_issued,'fault_started_utc':fault_stopped_at,
          'recovery_started_utc':recovery_started_at,'experiment_finished_utc':finish_at,
          'container_running_at_end':restore_state,'availability_by_phase':status_summary(samples),
          'probe_sample_count':len(samples),'ingestion_result_file':str(next((directory/'background_ingestion').glob('*/result.json'),'')),
          'ingestion_integrity_pass':ingest.get('integrity_pass') if ingest else None,
          'ingestion_vaccination_target':ingest['vaccination']['target_records'] if ingest else None,
          'ingestion_vaccinations_acknowledged':ingest['vaccination']['acknowledged_records'] if ingest else None,
          'ingestion_sensor_target':ingest['sensor']['target_records'] if ingest else None,
          'ingestion_sensors_acknowledged':ingest['sensor']['acknowledged_records'] if ingest else None,
          'ingestion_reconciliation':ingest.get('annex_c_reconciliation') if ingest else None,
          'background_error':outcome['exception'],
          'method_note':'Single-host Docker fault injection; three-node services share one physical host. A 200 health response is not proof of database write availability. Probe phases measured independently of ingestion.',
          'limitation':'A positive reconciliation result is observed resilience under this fault, not proof of arbitrary multi-zone failure tolerance.'}
        json_dump(directory/'fault_summary.json',report)
        print(f'E4 EVIDENCE: {directory}',flush=True)
        print(f'E4 FINAL: fault_injected={killed} restored={restore_state} ingestion_integrity={report["ingestion_integrity_pass"]} '
              f'vax={report["ingestion_vaccinations_acknowledged"]}/{report["ingestion_vaccination_target"]}',flush=True)
    if not (killed and report['container_running_at_end'] and report['ingestion_integrity_pass']):
        print('E4 WARNING: check fault_summary.json and all sent/ack/database evidence. Do not report PASS without verification.',file=sys.stderr)
        return 2
    return 0

def main():
    parser=argparse.ArgumentParser(description='E4 controlled fault injection (stops a single named container, restarts it, logs evidence)')
    parser.add_argument('--mode',choices=('quick','full'),default='quick')
    parser.add_argument('--fault',choices=tuple(TARGETS),default='api2')
    parser.add_argument('--confirm-disruption',action='store_true',help='Required to authorize stopping the named NIDH container')
    parser.add_argument('--url',default='http://127.0.0.1:8080')
    parser.add_argument('--k',type=int,choices=(20,10,5,2,1),default=20)
    parser.add_argument('--probe-timeout',type=float,default=4)
    parser.add_argument('--drain-seconds',type=int,default=180)
    args=parser.parse_args()
    args.url=args.url.rstrip('/')
    if not 1 <= args.probe_timeout <= 10 or not 20 <= args.drain_seconds <= 900:
        parser.error('Invalid probe/drain settings.')
    return run_experiment(args)

if __name__=='__main__':
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print('INTERRUPTED; fault controller attempted restoration in finally. Inspect Docker health and evidence.',file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print('E4 STOPPED: '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        sys.exit(1)
