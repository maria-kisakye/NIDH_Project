"""Annex B vaccination batch generator + append-only Annex C sent/ack ledgers.

Pure Python standard library. Uses local synthetic manifest for stable retry payload.
Only generates synthetic data and never sends an SMS or real identifiers.
"""
import argparse
import json
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

VACCINES = ('BCG','OPV','PENTA','PCV','ROTA','IPV','MCV')

def iso(dt=None):
    return (dt or datetime.now(timezone.utc)).isoformat(timespec='milliseconds')

def compact(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(',',':'))

def make_record(seed, index, k, timestamp, rng):
    facility_count = 3200 // k
    child_num = (seed * 5000 + index) % 1_000_000
    # Both explicit format requirements and the blanket synthetic-prefix rule are met.
    item = {
        'record_id': 'SYN-' + str(uuid.uuid4()),
        'child_id': f'SYN-{child_num:010d}',
        'facility_id': f'SYN-F{(index % facility_count) + 1:04d}',
        'district': f'SYN-D{(index % 150) + 1:03d}',
        'vaccine_code': VACCINES[index % len(VACCINES)],
        'dose_no': 1 + ((index // len(VACCINES)) % 3),
        'batch_no': f'SYN-VIAL-{seed:06d}-{index//50:05d}',
        'device_id': f'SYN-DEVICE-{(index % facility_count)+1:04d}',
        'administered_at': timestamp.isoformat(timespec='seconds'),
        'device_ts': (timestamp + timedelta(seconds=rng.randint(-120,120))).isoformat(timespec='seconds'),
        'padding': '',
    }
    raw_size = len(compact(item).encode('utf-8'))
    if raw_size > 1024:
        raise RuntimeError('Base record exceeds 1KB')
    item['padding'] = 'x' * (1024-raw_size)
    assert len(compact(item).encode('utf-8')) == 1024
    assert uuid.UUID(item['record_id'][4:]).version == 4
    return item

def jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as out:
        for row in rows:
            out.write(compact(row)+'\n')

def request_json(url, method='GET', data=None, key=None, timeout=20):
    headers = {'Content-Type':'application/json'}
    if key: headers['Idempotency-Key']=key
    body = compact(data).encode('utf-8') if data is not None else None
    req = Request(url, data=body, headers=headers, method=method)
    try:
        with urlopen(req,timeout=timeout) as resp:
            return resp.status,json.load(resp)
    except HTTPError as exc:
        return exc.code,exc.read().decode('utf-8','replace')

parser=argparse.ArgumentParser(description='NIDH Annex B synthetic data and Annex C audit')
parser.add_argument('--count', type=int, default=20)
parser.add_argument('--seed', type=int, default=57)
parser.add_argument('--k', type=int, default=20, choices=[20,10,5,2,1])
parser.add_argument('--url', default='http://127.0.0.1:8000')
parser.add_argument('--generate-only', action='store_true')
parser.add_argument('--timeout', type=int, default=30)
a=parser.parse_args()
if not 1<=a.count<=500:
    parser.error('--count must be 1..500 (batch-size examination limit)')
if a.seed < 0 or a.seed > 100000:
    parser.error('--seed must be in 0..100000')

root=Path(__file__).resolve().parent.parent
manifest_dir=root/'evidence'/'m4'/'annex_b_manifests'
manifest_dir.mkdir(parents=True, exist_ok=True)
key=f'SYN-ANNEXB-K{a.k}-S{a.seed}-N{a.count}'
manifest=manifest_dir/(key+'.json')
if manifest.exists():
    data=json.loads(manifest.read_text(encoding='utf-8'))
    records=data['records']
    if len(records)!=a.count:
        sys.exit('Manifest length differs from requested count')
    print('Reusing saved manifest and exact record IDs for retry:',manifest)
else:
    rng=random.Random(a.seed)
    timestamp=datetime.now(timezone.utc)
    records=[make_record(a.seed,i,a.k,timestamp,rng) for i in range(a.count)]
    data={'batch_key':key, 'scale_divisor':a.k,'created_at':iso(timestamp),'records':records}
    manifest.write_text(json.dumps(data,indent=2,ensure_ascii=False),encoding='utf-8')
    print('Created synthetic manifest:',manifest)
print('Record count:',len(records),'Payload bytes per record:',len(compact(records[0]).encode()))
print('UUIDv4 records:', all(uuid.UUID(r['record_id'][4:]).version==4 for r in records))
print('Vaccine coverage:', sorted(set(r['vaccine_code'] for r in records)))
if a.generate_only:
    print('GENERATE ONLY — no API request made')
    sys.exit(0)

attempt_id=str(uuid.uuid4())
log_dir=root/'evidence'/'m4'/'annex_c_logs'
jsonl(log_dir/'sent.jsonl', (
    {'sent_at':iso(), 'attempt_id':attempt_id,'batch_key':key,'record_id':r['record_id']}
    for r in records
))
try:
    code, result=request_json(a.url.rstrip('/')+'/batches','POST',{'records':records},key=key,timeout=a.timeout)
except (URLError,TimeoutError) as exc:
    sys.exit(f'NETWORK FAILURE — sent log saved, no acknowledgement log: {exc}')
print('POST HTTP',code,result)
if code!=202:
    sys.exit('No positive acknowledgement — ack log deliberately NOT updated.')
jsonl(log_dir/'ack.jsonl', (
    {'ack_at':iso(), 'attempt_id':attempt_id,'batch_key':key,'record_id':r['record_id'],'http':code}
    for r in records
))
for _ in range(60):
    try:
        status,body=request_json(a.url.rstrip('/')+'/batches/'+key,timeout=5)
    except (URLError,TimeoutError):
        time.sleep(.5)
        continue
    if status==200:
        if body.get('status')=='COMPLETED':
            print('COMPLETED:',body.get('accounted_records'),'/',body.get('expected_records'),body.get('outcomes'))
            break
    time.sleep(.5)
else:
    print('Batch still processing or status unavailable; check later.')
print('Append-only audit logs:',log_dir)
