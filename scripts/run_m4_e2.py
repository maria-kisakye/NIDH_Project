"""NIDH Milestone 4 / Annex A E2 campaign and step-stress runner.

Requires the independently installed scripts/run_m4_e1.py next to this file.
Standard library only + Docker CLI; no application or infrastructure edits.
Distinct run IDs, per-attempt append-only sent/ack logs, read-only YSQL reconciliation.
"""
from __future__ import annotations
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import random
import sys
import threading
import time
import uuid

try:
    import run_m4_e1 as e1
except ImportError as ex:
    raise SystemExit('Missing scripts/run_m4_e1.py from the successful E1 installation') from ex

ROOT = Path(__file__).resolve().parent.parent
E2_DIR = ROOT / 'evidence' / 'm4' / 'e2'
# Reuse the E1 child reservation file so E1/E2 do NOT generate overlapping child IDs.
# Do not delete it; it is intentionally shared across experiments.
CHILD_STATE = ROOT / 'evidence' / 'm4' / 'e1' / '_child_counter.json'

# Area of the trapezoid in "national-equivalent" records at scaled plateau.
RAMP_SECONDS, PLATEAU_SECONDS, DECAY_SECONDS = 300, 900, 600
BURST_SECONDS = RAMP_SECONDS + PLATEAU_SECONDS + DECAY_SECONDS
STRESS_SECONDS = 300


def burst_area(plateau: float) -> float:
    return plateau * (RAMP_SECONDS / 2 + PLATEAU_SECONDS + DECAY_SECONDS / 2)


def burst_time_for_record(index_last: int, total: int, plateau: float) -> float:
    """Inverse trapezoid integral. Last record's scheduled time, in seconds.

    Normalize the prescribed 55,000 exact records to the stated, rounded 815/k
    plateau; the 5/15/10-minute time shape remains unchanged.
    """
    if index_last < 0 or index_last >= total:
        raise ValueError('Record index outside the prescribed burst')
    area = burst_area(plateau)
    position = ((index_last + 0.5) / total) * area
    ramp_area = plateau * RAMP_SECONDS / 2
    flat_area = plateau * PLATEAU_SECONDS
    if position <= ramp_area:
        return math.sqrt(2 * position * RAMP_SECONDS / plateau)
    if position <= ramp_area + flat_area:
        return RAMP_SECONDS + (position - ramp_area) / plateau
    remaining = position - ramp_area - flat_area
    ratio = max(0.0, 1.0 - 2 * remaining / (plateau * DECAY_SECONDS))
    return RAMP_SECONDS + PLATEAU_SECONDS + DECAY_SECONDS * (1 - math.sqrt(ratio))


def integrated_burst_by(t: float, plateau: float) -> float:
    t = max(0.0, min(BURST_SECONDS, t))
    if t <= RAMP_SECONDS:
        return plateau * t * t / (2 * RAMP_SECONDS)
    first = plateau * RAMP_SECONDS / 2
    if t <= RAMP_SECONDS + PLATEAU_SECONDS:
        return first + plateau * (t - RAMP_SECONDS)
    u = t - RAMP_SECONDS - PLATEAU_SECONDS
    return first + plateau * PLATEAU_SECONDS + plateau * (u - u*u/(2*DECAY_SECONDS))


def stage_parameters(k: int, stage: str) -> tuple[int,int,int,float,float]:
    plateau = 815.0 / k
    sensor = 53.0 / k
    if stage == 'quick':
        return 20, 120, 20, 6.0, 1.0
    if stage == 'burst':
        # 1.1 million / k exact. Plateau 815/k is rounded in the exam.
        total = 1_100_000 // k
        return BURST_SECONDS, total, round(sensor*BURST_SECONDS), total/BURST_SECONDS, sensor
    if stage == 'stress2':
        rate = 2 * plateau
        return STRESS_SECONDS, round(rate*STRESS_SECONDS), round(sensor*STRESS_SECONDS), rate, sensor
    if stage == 'stress3':
        rate = 3 * plateau
        return STRESS_SECONDS, round(rate*STRESS_SECONDS), round(sensor*STRESS_SECONDS), rate, sensor
    raise ValueError(f'Unknown stage: {stage}')


class StageRunner(e1.Runner):
    def __init__(self, args, stage: str):
        self.stage = stage
        seconds, target_vax, target_sensor, average_rate, sensor_rate = stage_parameters(args.k,stage)
        # Change E1 output directory but retain E1 counter to prevent duplicate child IDs.
        e1.EVIDENCE = E2_DIR
        e1.STATE = CHILD_STATE
        super().__init__(args, 1, seconds, average_rate, sensor_rate)
        assert self.vcount == target_vax and self.scount == target_sensor
        new_id = 'SYN-M4-E2-' + stage.upper() + '-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:6]
        new_directory = E2_DIR / new_id
        self.dir.rename(new_directory)
        self.dir = new_directory
        self.run_id = new_id
        self.vprefix = new_id + '-V-'
        self.sprefix = new_id + '-S-'
        self.log_lock = threading.Lock()
        self.max_outstanding = args.max_inflight
        self.pending_sem = threading.BoundedSemaphore(args.max_inflight)
        self.progress_counters = defaultdict(int)
        self.dispatch_times = {'vax': [], 'sensor': []}
        self.ack_times = {'vax': [], 'sensor': []}
        self.max_observed_outstanding = 0
        self.current_outstanding = 0
        self.backpressure_seconds = 0.0
        self.last_status_sec = -1

    def planned_second(self, stream: str, end_index: int) -> float:
        total = self.vcount if stream == 'vax' else self.scount
        if self.stage == 'burst' and stream == 'vax':
            return burst_time_for_record(end_index,total,815/self.args.k)
        return ((end_index + 0.5) / total) * self.seconds

    def _logged(self, path, rows):
        with self.log_lock:
            e1.log_rows(path,rows)

    def _transmit(self, stream: str, key: str, records: list[dict], scheduled_second: float, attempt_id: str):
        vaccine = stream == 'vax'
        route = '/batches' if vaccine else '/sensors/batches'
        body = {'records': records} if vaccine else {'readings':records}
        idkey = 'record_id' if vaccine else 'reading_id'
        ids = [r[idkey] for r in records]
        n=len(records)
        dispatch_second=round(time.monotonic()-self.start,3)
        stamp=e1.utc()
        try:
            self._note(stream,{'sent_records':n})
            # Annex C log before *each* network attempt. Same UUIDs are retried.
            response_ok=False
            for attempt in range(self.args.retries+1):
                self._logged(self.dir/f'{stream}_sent.jsonl', [dict(attempt_id=attempt_id,run_id=self.run_id,batch_key=key,sent_at=e1.utc(),record_id=i,attempt=attempt+1) for i in ids])
                status, response, duration, error=e1.http(self.args.url+route,'POST',body,key,self.args.timeout)
                self._note(stream,{'attempts':1,'latency':duration,'last_request':e1.utc(),'first_request':stamp})
                self._logged(self.dir/f'{stream}_requests.jsonl',[dict(run_id=self.run_id,batch_key=key,attempt=attempt+1,http_status=status,error=error,response_ms=duration,at=e1.utc(),count=n,scheduled_elapsed_s=round(scheduled_second,3),dispatch_elapsed_s=dispatch_second)])
                if status==202:
                    response_ok=True
                    self._note(stream,{'accepted_records':n,'success_batches':1})
                    self._logged(self.dir/f'{stream}_ack.jsonl',[dict(attempt_id=attempt_id,run_id=self.run_id,batch_key=key,ack_at=e1.utc(),record_id=i,http=202) for i in ids])
                    break
                self._note(stream,{'error':str(status) if status is not None else 'network'})
                if attempt < self.args.retries:
                    time.sleep(min(2.0, .20*(2**attempt))+random.uniform(0,.08))
            acknowledged_second=round(time.monotonic()-self.start,3)
            self._logged(self.dir/f'{stream}_batch_times.jsonl',[dict(at=e1.utc(),stream=stream,batch_key=key,count=n,scheduled_second=round(scheduled_second,3),dispatched_second=dispatch_second,completed_second=acknowledged_second,acknowledged=response_ok)])
            with self.lock:
                self.dispatch_times[stream].append((dispatch_second,n))
                if response_ok: self.ack_times[stream].append((acknowledged_second,n))
            if not response_ok:
                self._note(stream,{'failed_batches':1})
        except Exception as exc:
            with self.lock:
                self.errors.append(f'{stream} transport exception: {type(exc).__name__}: {exc}')
            self._note(stream,{'failed_batches':1})
        finally:
            with self.lock: self.current_outstanding -= 1
            self.pending_sem.release()

    def producer(self, stream: str):
        vaccine = stream=='vax'
        total=self.vcount if vaccine else self.scount
        size=self.args.vax_batch if vaccine else self.args.sensor_batch
        seq=0
        try:
            with ThreadPoolExecutor(max_workers=self.args.workers if vaccine else self.args.sensor_workers,thread_name_prefix=stream) as pool:
                while seq < total:
                    n=min(size,total-seq)
                    scheduled=self.planned_second(stream,seq+n-1)
                    wait=self.start+scheduled-time.monotonic()
                    if wait>0: time.sleep(wait)
                    if time.monotonic()>self.end+self.args.allowed_overrun:
                        with self.lock:
                            self.errors.append(f'{stream} producer ran beyond prescribed experiment by more than {self.args.allowed_overrun}s. Some records were never submitted.')
                        break
                    blocked_at=time.monotonic()
                    self.pending_sem.acquire()
                    with self.lock:
                        self.backpressure_seconds+=time.monotonic()-blocked_at
                        self.current_outstanding+=1
                        self.max_observed_outstanding=max(self.max_observed_outstanding,self.current_outstanding)
                    if time.monotonic()>self.end+self.args.allowed_overrun:
                        with self.lock: self.current_outstanding-=1
                        self.pending_sem.release()
                        with self.lock: self.errors.append(f'{stream} producer could not dispatch all batches before overrun limit')
                        break
                    key=(self.vprefix if vaccine else self.sprefix)+f'{seq//size:06d}'
                    when=self.vax_now
                    if vaccine:
                        records=[e1.make_vax(self.child_start+seq+i,self.facility_count,self.run_id,when,seq+i) for i in range(n)]
                    else:
                        records=[e1.make_sensor(seq+i,self.sensor_count,self.sensor_epoch) for i in range(n)]
                    attempt_id=uuid.uuid4().hex
                    self.produced_batches[stream]+=1
                    pool.submit(self._transmit,stream,key,records,scheduled,attempt_id)
                    seq+=n
                # Executor context waits for all dispatched requests, including retries.
        except Exception as exc:
            with self.lock: self.errors.append(f'{stream} producer crashed: {type(exc).__name__}: {exc}')

    def _minute_bins(self, stream: str) -> list[dict]:
        disp=defaultdict(int); ack=defaultdict(int)
        for sec,count in self.dispatch_times[stream]: disp[max(0,int(sec//60))]+=count
        for sec,count in self.ack_times[stream]: ack[max(0,int(sec//60))]+=count
        output=[]
        for minute in range(math.ceil(self.seconds/60)):
            t1=minute*60;t2=min(self.seconds,(minute+1)*60)
            if self.stage=='burst' and stream=='vax':
                target=(integrated_burst_by(t2,815/self.args.k)-integrated_burst_by(t1,815/self.args.k))*self.vcount/burst_area(815/self.args.k)
            else:
                target=(t2-t1)*(self.vcount if stream=='vax' else self.scount)/self.seconds
            output.append({'minute':minute+1,'phase':('ramp' if minute<5 else 'plateau' if minute<20 else 'decay') if self.stage=='burst' else self.stage,
                           'target_records_calculated':round(target,2),'dispatched_records_measured':disp[minute], 'acknowledged_records_measured':ack[minute],
                           'ack_rate_per_second_measured':round(ack[minute]/(t2-t1),3)})
        # Separate late acknowledgements from the prescribed observation window.
        late_disp=sum(v for key,v in disp.items() if key>=math.ceil(self.seconds/60))
        late_ack=sum(v for key,v in ack.items() if key>=math.ceil(self.seconds/60))
        if late_disp or late_ack:
            output.append({'phase':'AFTER_TEST_WINDOW','dispatched_records_measured':late_disp,'acknowledged_records_measured':late_ack})
        return output

    def finalize(self):
        report=super().finalize()
        report['experiment']=('QUICK E2 HARNESS TEST - NOT AN E2 EXAM RUN' if self.stage=='quick' else 'E2 '+self.stage.upper())
        report['e2_stage']=self.stage
        report['configured_targets']['campaign_plateau_vax_per_second_calculated']=round(815/self.args.k,4)
        report['configured_targets']['burst_exact_records_calculated']=1_100_000//self.args.k
        report['configured_targets']['shape']={'ramp_seconds':300,'plateau_seconds':900,'decay_seconds':600} if self.stage=='burst' else {'constant_rate':True}
        report['concurrent_http_workers']={'vaccination':self.args.workers,'sensor':self.args.sensor_workers,'outstanding_cap_shared':self.args.max_inflight,'peak_observed_outstanding':self.max_observed_outstanding}
        report['emitter_backpressure_seconds_measured']=round(self.backpressure_seconds,3)
        report['by_minute']={'vaccination':self._minute_bins('vax'),'sensor':self._minute_bins('sensor')}
        report['warnings']=[
            'The 815/k plateau is rounded in Annex A: its ideal trapezoid area differs slightly from the prescribed 1.1 million/k total; the runner preserves the exact total and duration.',
            'Minute-binned HTTP acknowledgements are not the same as database commit timestamps.',
            'A failed/saturated stage is valid evidence: report errors, queue accumulation, and the achieved rate honestly.',
            'Do not infer a saturation threshold from configured rates alone; assess measured throughput, queue depth and errors.',
            'Shared child-ID counter with E1 protects run-scoped uniqueness. Do not delete evidence/m4/e1/_child_counter.json.',
        ]
        e1.write_json(self.dir/'result.json',report)
        return report


def run_stage(args,stage):
    runner=StageRunner(args,stage)
    result=runner.run()
    print(f"STAGE={stage}: vax {result['vaccination']['acknowledged_records']}/{result['vaccination']['target_records']} "
          f"sensor {result['sensor']['acknowledged_records']}/{result['sensor']['target_records']} "
          f"p50={result['vaccination']['request_latency_ms']['p50']}ms "
          f"p95={result['vaccination']['request_latency_ms']['p95']}ms "
          f"p99={result['vaccination']['request_latency_ms']['p99']}ms "
          f"HTTP_errors={result['vaccination']['http_error_count']} integrity={result['integrity_pass']} ", flush=True)
    print('SAVED:',runner.dir/'result.json',flush=True)
    return result


def main():
    p=argparse.ArgumentParser(description='NIDH E2 30-minute campaign + independent 2x/3x stress tests')
    p.add_argument('--mode',choices=('quick','burst','stress2','stress3','e2-all'),default='quick')
    p.add_argument('--k',type=int,choices=(20,10,5,2,1),default=20)
    p.add_argument('--url',default='http://127.0.0.1:8080')
    p.add_argument('--vax-batch',type=int,default=20)
    p.add_argument('--sensor-batch',type=int,default=8)
    p.add_argument('--workers',type=int,default=8)
    p.add_argument('--sensor-workers',type=int,default=2)
    p.add_argument('--max-inflight',type=int,default=24)
    p.add_argument('--timeout',type=float,default=20.0)
    p.add_argument('--retries',type=int,default=1)
    p.add_argument('--sample-seconds',type=float,default=12.0)
    p.add_argument('--docker-sample-every',type=int,default=2)
    p.add_argument('--drain-seconds',type=int,default=180)
    p.add_argument('--allowed-overrun',type=float,default=20.0)
    args=p.parse_args()
    if not 1<=args.vax_batch<=500 or not 1<=args.sensor_batch<=500 or args.workers<1 or args.sensor_workers<1 or args.max_inflight<args.workers+args.sensor_workers or args.retries<0 or args.sample_seconds<=0:
        p.error('Invalid batch sizes, concurrency or sampling. Keep max-inflight >= workers+sensor-workers.')
    args.url=args.url.rstrip('/')
    if not CHILD_STATE.exists():
        p.error('E1 child reservation file missing: evidence/m4/e1/_child_counter.json. Do not start E2 until E1 state is available, to prevent duplicate synthetic child IDs.')
    e1.check_gateway(args.url)
    stages=['quick'] if args.mode=='quick' else ['burst','stress2','stress3'] if args.mode=='e2-all' else [args.mode]
    print('E2 scale divisor k=',args.k,'; plateau=',round(815/args.k,3),'vaccinations/s; full campaign=',1_100_000//args.k,'records',flush=True)
    results=[]
    for i,stage in enumerate(stages):
        result=run_stage(args,stage)
        results.append(result)
        if i<len(stages)-1:
            print('Between-stage cool-down: 15 seconds (preserves existing datasets).',flush=True)
            time.sleep(15)
    if args.mode=='e2-all':
        summary={'experiment':'E2 BURST AND STEP STRESS','k':args.k,'created_utc':e1.utc(),'runs':[]}
        for r in results:
            summary['runs'].append({'run_id':r['run_id'],'stage':r['e2_stage'],'duration_s':r['experiment_seconds'],
                                    'vax_target_records':r['vaccination']['target_records'],'vax_acknowledged_records':r['vaccination']['acknowledged_records'],
                                    'vax_ack_rate_measured':r['vaccination']['acknowledged_records_per_experiment_second'],
                                    'vax_http_errors':r['vaccination']['http_error_count'],'vax_p95_ms':r['vaccination']['request_latency_ms']['p95'],
                                    'integrity_pass':r['integrity_pass'],'queue_depth_peaks':r['monitoring_and_resources']['queue_lag_proxy_peak']})
        summary['note']='Stress stages can legitimately fail or saturate; retain results, and analyse first observed saturation by throughput, queue depth, latency and error evidence.'
        e1.write_json(E2_DIR/'e2_three_stage_summary.json',summary)
        print('SAVED THREE-STAGE SUMMARY:',E2_DIR/'e2_three_stage_summary.json',flush=True)
    if args.mode=='quick':
        return 0 if results[0]['integrity_pass'] else 2
    # A stage can saturate while still providing valid E2 experimental evidence.
    # Return 2 if any stage lacked integrity to draw attention to the observation.
    return 0 if all(x['integrity_pass'] for x in results) else 2


if __name__=='__main__':
    try: sys.exit(main())
    except KeyboardInterrupt:
        print('INTERRUPTED: keep partial logs, do not report this as a completed E2 run.',file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print(f'FAILED: {type(exc).__name__}: {exc}',file=sys.stderr)
        sys.exit(1)
