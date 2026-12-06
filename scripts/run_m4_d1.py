"""D1 (Annex C): immediately SIGKILL the exact HTTP ingress API node after 202.

Synthetic test on local NIDH Docker environment only. The API at localhost:8000 is
unambiguously nidh-api-1, unlike the two-backend nginx gateway. The service uses
RabbitMQ quorum publisher confirmation before 202 and subsequent async DB writes.

Safety: explicit opt-in, strict named-container allowlist, preflight, one fault at a
time, and best-effort restoration in finally. Never deletes volumes or data.
"""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_m4_e1 as e1

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / 'evidence' / 'm4' / 'd1'
CONTAINER = 'nidh-api-1'
DIRECT_URL = 'http://127.0.0.1:8000'
RUNID_PREFIX = 'SYN-M4-D1-'
REQUIRED = ('nidh-api-1', 'nidh-api2-1', 'nidh-gateway-1',
            'nidh-rabbit1-1', 'nidh-rabbit2-1', 'nidh-rabbit3-1',
            'nidh-yb1-1', 'nidh-yb2-1', 'nidh-yb3-1',
            'nidh-worker0-1', 'nidh-worker1-1', 'nidh-worker2-1')


def docker(*argv: str, timeout: float = 60) -> dict:
    cmd = ['docker', *argv]
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        return {'cmd': cmd, 'rc': p.returncode, 'stdout': p.stdout[-1500:],
                'stderr': p.stderr[-1500:], 'elapsed_ms': round((time.monotonic()-t0)*1000,3)}
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {'cmd': cmd, 'rc': -1, 'stderr': str(exc),
                'elapsed_ms': round((time.monotonic()-t0)*1000,3)}


def is_running(container: str) -> bool:
    if container not in REQUIRED:
        raise RuntimeError('Unexpected Docker container requested')
    p=docker('inspect', '--format', '{{.State.Running}}', container, timeout=20)
    return p['rc']==0 and p['stdout'].strip()=='true'


def wait_direct_api(timeout_seconds: float) -> tuple[bool, float, list[dict]]:
    start=time.monotonic()
    probes=[]
    while time.monotonic()-start < timeout_seconds:
        if is_running(CONTAINER):
            status, _, latency, error=e1.http(DIRECT_URL+'/health', timeout=3)
            record={'at':e1.utc(),'http_status':status,'latency_ms':latency,'error':error}
            probes.append(record)
            if status==200:
                return True, round(time.monotonic()-start,3), probes
        time.sleep(.65)
    return False, round(time.monotonic()-start,3), probes


def preflight():
    failed = [name for name in REQUIRED if not is_running(name)]
    if failed:
        raise RuntimeError('D1 preflight stopped; required container(s) absent: '+', '.join(failed))
    e1.check_gateway('http://127.0.0.1:8080')
    st,_,_,err=e1.http(DIRECT_URL+'/health',timeout=8)
    if st!=200:
        raise RuntimeError(f'API direct port {DIRECT_URL} must be HTTP 200: {st} ({err})')
    # Confirm the direct port maps to the exact node we will hard-kill.
    p=docker('port', CONTAINER, '8000/tcp', timeout=20)
    if p['rc']!=0 or '8000' not in p.get('stdout',''):
        raise RuntimeError('Could not verify direct port 8000 is mapped to nidh-api-1')
    obs,body,_,error=e1.http('http://127.0.0.1:8080/system/observability',timeout=10)
    if obs!=200 or not isinstance(body,dict):
        raise RuntimeError('Monitoring unavailable: '+str(error))
    pending={k: v for k,v in (body.get('queue_lag_proxy') or {}).items()
             if int(v.get('ready_messages') or 0)>0 or int(v.get('unacknowledged_messages') or 0)>0}
    if pending:
        raise RuntimeError('Queues not drained before D1; inspect backlog first: '+str(pending)[:400])
    print('D1 PREFLIGHT PASS: known ingress API target, replicas, 3 quorum brokers, YSQL and drained queues',flush=True)


def db_trial(key: str, expected: int, ack_ids: set[str], drain_seconds: int) -> dict:
    start=time.monotonic()
    last=None
    errors=[]
    while time.monotonic()-start <= drain_seconds:
        try:
            totals=e1.db_batch_count(key)
            stored=e1.stored_ids(key)
            last={'batch_count': totals[0], 'completed_batches':totals[1],
                  'expected_records':totals[2], 'accounted_records':totals[3],
                  'stored_count':len(stored),'missing_count':len(ack_ids-stored),
                  'phantom_count':len(stored-ack_ids),
                  'sample_missing':sorted(ack_ids-stored)[:4],
                  'elapsed_seconds':round(time.monotonic()-start,3)}
            if totals[0]==totals[1]==1 and totals[2]==totals[3]==expected and stored==ack_ids:
                last['pass']=True
                return last
        except Exception as exc:
            errors.append(f'{type(exc).__name__}: {str(exc)[:250]}')
        time.sleep(2)
    if last is None:
        last={'pass': False, 'error':'Database verification did not complete'}
    else:
        last['pass']=False
    last['query_errors_last_three']=errors[-3:]
    return last


def run(args):
    if not args.confirm_disruption:
        raise RuntimeError('This test hard-kills a live API container after each HTTP 202. Explicit --confirm-disruption required.')
    trials=2 if args.mode=='quick' else 20
    if args.batch_size < 1 or args.batch_size > 100:
        raise RuntimeError('Batch size must be 1..100')
    preflight()
    runid=RUNID_PREFIX+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:6]
    directory=EVIDENCE/runid
    directory.mkdir(parents=True,exist_ok=False)
    # Use the same persistent global synthetic child-ID allocator as E1-E5.
    child_start=e1.allocate_children(trials*args.batch_size)
    e1.write_json(directory/'configuration.json', {
        'experiment':'D1: immediate post-ack HTTP ingress-node SIGKILL',
        'run_id':runid,'mode':args.mode,'trials_required':trials,'batch_size':args.batch_size,
        'direct_ingress_url':DIRECT_URL,'fault_container':CONTAINER,
        'k':20,'created_utc':e1.utc(),'acknowledgement':'HTTP 202 only after RabbitMQ quorum publisher-confirm; client does not wait for DB commit',
        'limitations':[
            'The deliberately killed node is the HTTP-ingress API replica that handled the request, not necessarily the RabbitMQ quorum leader.',
            'The measured ack-to-kill interval includes evidence logging and Docker CLI startup; it is not zero milliseconds.',
            'Workers may process records before the kill command completes; no claim of simultaneous broker/database crash.',
            'All containers run on one physical machine and a single logical zone.'
        ],
        'safety':'Exactly one named API container; no volume deletion; restored in finally; stop on any failed trial.'})
    print(f'D1 {args.mode.upper()}: {trials} immediate post-ack SIGKILL trials, {args.batch_size} records/trial; target={CONTAINER}',flush=True)
    trials_info=[]
    stopping_reason=None
    all_ids=set()
    try:
        for index in range(trials):
            if not is_running(CONTAINER):
                stopping_reason=f'Trial {index+1}: API not running before submission'
                break
            status,_,_,_=e1.http(DIRECT_URL+'/health',timeout=4)
            if status!=200:
                stopping_reason=f'Trial {index+1}: API not HTTP200 before submission'
                break
            key=runid+'-V-'+f'{index+1:04d}'
            when=datetime.now(timezone.utc)
            recs=[e1.make_vax(child_start+index*args.batch_size+i,160,runid,when,index*args.batch_size+i)
                  for i in range(args.batch_size)]
            ids={r['record_id'] for r in recs}
            all_ids.update(ids)
            e1.log_rows(directory/'vax_sent.jsonl',[
                {'trial':index+1,'batch_key':key,'record_id':record_id,'sent_at':e1.utc()}
                for record_id in sorted(ids)])
            st,body,client_ms,error=e1.http(DIRECT_URL+'/batches','POST',{'records':recs},key,timeout=args.http_timeout)
            ack_monotonic=time.monotonic()
            ack_utc=e1.utc()
            event={'trial':index+1,'key':key,'http_status':st,'http_latency_ms':client_ms,
                   'http_error':error,'response':body,'ack_received_at':ack_utc,'target':CONTAINER}
            if st!=202:
                e1.log_rows(directory/'trial_events.jsonl',[{**event,'action':'not_acknowledged_no_kill'}])
                stopping_reason=f'Trial {index+1}: HTTP {st}; no acknowledgement, no kill'
                break
            # Per Annex C, append the ACK record before any disruption.
            e1.log_rows(directory/'vax_ack.jsonl',[
                {'trial':index+1,'batch_key':key,'record_id':record_id,'ack_at':ack_utc,'http_status':202}
                for record_id in sorted(ids)])
            kill_invoked_at=e1.utc()
            ack_to_kill_invoke_ms=round((time.monotonic()-ack_monotonic)*1000,3)
            # Hard kill occurs before any status query, database verification or wait.
            kill=docker('kill','--signal','SIGKILL',CONTAINER,timeout=35)
            ack_to_kill_done_ms=round((time.monotonic()-ack_monotonic)*1000,3)
            event.update({'action':'kill_after_202','kill_invoked_at':kill_invoked_at,
                          'ack_to_kill_invoked_ms':ack_to_kill_invoke_ms,
                          'ack_to_kill_command_returned_ms':ack_to_kill_done_ms,'kill':kill})
            e1.log_rows(directory/'trial_events.jsonl',[event])
            # Restore unconditionally, also when the fault command has an error.
            if not is_running(CONTAINER):
                start=docker('start',CONTAINER,timeout=80)
            else:
                start={'cmd':['docker','start',CONTAINER], 'rc':0,'stdout':'Already running via restart policy'}
            ready,readiness_s,probes=wait_direct_api(args.readiness_timeout)
            e1.log_rows(directory/'trial_events.jsonl',[
                {'trial':index+1,'key':key,'action':'restore_and_ready','at':e1.utc(),
                 'docker_start':start,'ready':ready,'readiness_seconds':readiness_s,'probe_count':len(probes)}])
            if kill['rc']!=0 or start['rc']!=0 or not ready:
                stopping_reason=f'Trial {index+1}: kill/restore/readiness failed; abort further kills'
                trials_info.append({'trial':index+1,'batch_key':key,'acknowledged':True,
                    'kill_returncode':kill['rc'],'restored':ready,'pass':False})
                break
            reconcile=db_trial(key,args.batch_size,ids,args.drain_seconds)
            result={'trial':index+1,'batch_key':key,'http_202':True,
                    'ack_to_kill_invoked_ms':ack_to_kill_invoke_ms,
                    'kill_command_returned_ms':ack_to_kill_done_ms,
                    'docker_kill_rc':kill['rc'],'docker_start_rc':start['rc'],
                    'api_ready_after_restart':ready,'api_readiness_seconds':readiness_s,
                    'data':reconcile,'pass':bool(reconcile.get('pass'))}
            trials_info.append(result)
            e1.log_rows(directory/'trial_results.jsonl',[result])
            print(f'D1 TRIAL {index+1}/{trials}: ack=202 killed=yes restored=yes '
                  f'stored={reconcile.get("stored_count",0)}/{args.batch_size} '
                  f'lost={reconcile.get("missing_count","?")} pass={result["pass"]} '
                  f'ack-to-kill-start={ack_to_kill_invoke_ms}ms',flush=True)
            if not result['pass']:
                stopping_reason=f'Trial {index+1}: post-recovery data reconciliation failed; no further fault'
                break
            if args.pause_between_trials > 0:
                time.sleep(args.pause_between_trials)
    finally:
        if not is_running(CONTAINER):
            recovery=docker('start',CONTAINER,timeout=90)
            e1.log_rows(directory/'trial_events.jsonl',[
                {'action':'finally_recovery','container':CONTAINER,'result':recovery,'at':e1.utc()}])

    sent_ids=set(); ack_ids=set()
    for file,dest in ((directory/'vax_sent.jsonl',sent_ids),(directory/'vax_ack.jsonl',ack_ids)):
        if file.exists():
            for line in file.open(encoding='utf8'):
                dest.add(json.loads(line)['record_id'])
    stored=set(); duplicates=[]; outcomes={}; final_error=None
    try:
        stored=e1.stored_ids(runid+'-V-')
        duplicates=e1.logical_duplicates(runid+'-V-')
        outcomes=e1.outcome_counts('batch_outcomes',runid+'-V-')
    except Exception as exc:
        final_error=f'{type(exc).__name__}: {exc}'
    missing=sorted(ack_ids-stored)
    phantom=sorted(stored-sent_ids)
    report={
        'experiment':'ANNEX C D1 immediate post-ack hard-kill trials',
        'run_id':runid,'mode':args.mode,'trials_required':trials,'trials_attempted':len(trials_info),
        'trials_passed':sum(bool(t.get('pass')) for t in trials_info),
        'records_sent_unique':len(sent_ids),'records_acknowledged_unique':len(ack_ids),
        'records_stored_unique':len(stored),'lost_acknowledged_count':len(missing),
        'phantom_count':len(phantom),'logical_duplicate_count':len(duplicates),
        'sample_lost':missing[:5], 'sample_phantoms':phantom[:5],'sample_duplicate_keys':duplicates[:5],
        'outcome_counts':outcomes,'reconciliation_error':final_error,
        'stopping_reason':stopping_reason,'target':CONTAINER,
        'final_target_running':is_running(CONTAINER),'trial_results':trials_info,
        'method_limits':[
            'The exact ingress HTTP node (direct localhost:8000 -> nidh-api-1) was hard-killed immediately after 202. Not a broker-leader or storage-node post-ack fault.',
            'Killing the ingress node tests the durability contract after a publisher-confirmed message; it does not independently measure RabbitMQ leader failover.',
            'The post-ack delay is measured; it may include logfile flush and Docker CLI invocation.',
            'Some records could be processed by workers before the kill; do not claim all were uncommitted at kill time.',
            'An empty queue is not sufficient for success; actual record IDs and batch outcomes are queried.',
        ],
        'created_utc':e1.utc(),
    }
    report['pass']=bool(len(trials_info)==trials and all(t.get('pass') for t in trials_info)
                and not stopping_reason and report['final_target_running']
                and not missing and not phantom and not duplicates and not final_error
                and len(ack_ids)==trials*args.batch_size and len(stored)==len(ack_ids)
                and outcomes.get('stored')==len(ack_ids))
    e1.write_json(directory/'d1_summary.json',report)
    print('D1 EVIDENCE:',directory,flush=True)
    print(f'D1 FINAL: passed_trials={report["trials_passed"]}/{trials}, '
          f'acknowledged={len(ack_ids)} stored={len(stored)} lost={len(missing)} '
          f'phantoms={len(phantom)} logical_duplicates={len(duplicates)} '
          f'api_running={report["final_target_running"]} pass={report["pass"]}',flush=True)
    if stopping_reason:
        print('D1 STOPPING REASON:',stopping_reason,flush=True)
    return 0 if report['pass'] else 2


def main():
    p=argparse.ArgumentParser(description='NIDH D1 20 hard-kills immediately after HTTP 202. Genuine faults: explicit consent required.')
    p.add_argument('--mode',choices=['quick','full'],default='quick')
    p.add_argument('--batch-size',type=int,default=20)
    p.add_argument('--http-timeout',type=float,default=15)
    p.add_argument('--readiness-timeout',type=float,default=45)
    p.add_argument('--drain-seconds',type=int,default=120)
    p.add_argument('--pause-between-trials',type=float,default=.5)
    p.add_argument('--confirm-disruption',action='store_true')
    args=p.parse_args()
    if args.http_timeout<3 or args.http_timeout>40 or args.readiness_timeout<10 or args.readiness_timeout>180 or args.drain_seconds<10 or args.drain_seconds>900:
        p.error('Timeout arguments out of safety bounds.')
    return run(args)

if __name__=='__main__':
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print('D1 INTERRUPTED: check docker ps and evidence; recovery is attempted in finally.',file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print('D1 STOPPED: '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        sys.exit(1)
