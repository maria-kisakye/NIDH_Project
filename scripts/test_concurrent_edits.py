"""E6 concurrent edits: 2 competing edits for each of N DISTINCT synthetic children.

Base vaccination batch must have reached COMPLETED before this script runs.
No actual person, clinical change, SMS or real phone is involved.
"""
import argparse
import concurrent.futures
import json
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def json_request(url, method, key, payload=None, timeout=20):
    body = json.dumps(payload, separators=(',', ':')).encode() if payload is not None else None
    req = Request(url, data=body, method=method,
                  headers={'Content-Type': 'application/json', 'X-NIDH-Editor-Key': key})
    try:
        with urlopen(req, timeout=timeout) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        try:
            details = json.loads(exc.read().decode('utf-8'))
        except Exception:
            details = {'detail': 'HTTP error'}
        return exc.code, details


def send_edit(barrier, url, key, record, version):
    rid = record['record_id']
    edit_id = 'SYN-EDIT-' + str(uuid.uuid5(uuid.NAMESPACE_URL, 'NIDH-E6:' + rid + ':' + str(version)))
    batch = 'SYN-CORR-' + str(version) + '-' + rid[-10:]
    payload = {'edit_id': edit_id, 'logical_clock': version, 'batch_no': batch}
    barrier.wait(timeout=15)
    for attempt in range(6):
        try:
            status, result = json_request(url + '/vaccinations/' + rid + '/edits', 'POST', key, payload, timeout=25)
            if status == 200:
                return {'status': 200, 'record_id': rid, 'version': version,
                        'replayed': bool(result.get('replayed')), 'edit_id': edit_id}
            if status not in (429, 502, 503, 504):
                return {'status': status, 'record_id': rid, 'version': version, 'error': result}
        except (URLError, TimeoutError, ConnectionError) as exc:
            result = {'network_error': type(exc).__name__}
        time.sleep(0.15 * (attempt + 1))
    return {'status': 0, 'record_id': rid, 'version': version, 'error': result}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--seed', type=int, default=61)
    p.add_argument('--k', type=int, default=20)
    p.add_argument('--base-count', type=int, default=100)
    p.add_argument('--children', type=int, default=10)
    p.add_argument('--pairs-per-wave', type=int, default=5)
    p.add_argument('--url', default='http://127.0.0.1:8080')
    a = p.parse_args()
    if not 1 <= a.children <= a.base_count <= 500:
        p.error('Require 1 <= children <= base-count <= 500')
    if not 1 <= a.pairs_per_wave <= 10:
        p.error('pairs-per-wave must be 1..10 for this laptop')
    root = Path(__file__).resolve().parent.parent
    manifest = root / 'evidence' / 'm4' / 'annex_b_manifests' / f'SYN-ANNEXB-K{a.k}-S{a.seed}-N{a.base_count}.json'
    if not manifest.exists():
        p.error('Base manifest not found. First run annex_b_client.py --count 100 --seed 61 --k 20 --url http://127.0.0.1:8080')
    records = json.loads(manifest.read_text(encoding='utf-8'))['records'][:a.children]
    if len(records) != a.children or len({r['child_id'] for r in records}) != a.children:
        p.error('Manifest does not contain N distinct synthetic children')
    env = root / '.env'
    if not env.exists():
        p.error('Missing .env. Use installer.')
    keys = dict(line.split('=', 1) for line in env.read_text(encoding='utf-8-sig').splitlines()
                if '=' in line and not line.lstrip().startswith('#'))
    key = keys.get('NIDH_EDITOR_KEY', '').strip().strip('"\'')
    if len(key) < 32:
        p.error('Mock editor key missing from .env')
    url = a.url.rstrip('/')
    results = []
    start = time.perf_counter()
    print(f'Starting TWO simultaneous synthetic edits for each of {a.children} distinct children. ')
    for first in range(0, a.children, a.pairs_per_wave):
        group = records[first:first+a.pairs_per_wave]
        barrier = threading.Barrier(2 * len(group))
        with concurrent.futures.ThreadPoolExecutor(max_workers=2*len(group)) as executor:
            futures = [executor.submit(send_edit, barrier, url, key, record, version)
                       for record in group for version in (1, 2)]
            for f in concurrent.futures.as_completed(futures):
                results.append(f.result())
        fail = [r for r in results if r['status'] != 200]
        if fail:
            print('Edit failure:', fail[:4])
            break
        print(f'Paired edits submitted: {min(first+len(group), a.children)}/{a.children} children', flush=True)
    log = root / 'evidence' / 'm4' / 'conflicts' / 'edit_requests.jsonl'
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open('a', encoding='utf-8') as out:
        for item in results:
            out.write(json.dumps({'at':datetime.now(timezone.utc).isoformat(), **item}) + '\n')
    succeeded = sum(r['status'] == 200 for r in results)
    print(f'Edit requests HTTP 200: {succeeded}/{2*a.children}; elapsed={time.perf_counter()-start:.2f}s')
    if succeeded != 2*a.children:
        raise SystemExit('FAIL: incomplete edits. Retrying this same script is safe; audit log retained.')
    correct = 0
    failed = []
    for record in records:
        code, effective = json_request(url + '/vaccinations/' + record['record_id'] + '/effective', 'GET', key)
        desired = 'SYN-CORR-2-' + record['record_id'][-10:]
        if (code == 200 and effective.get('winning_logical_clock') == 2
                and effective.get('effective_batch_no') == desired
                and effective.get('source') == 'CORRECTION_OVERLAY'
                and effective.get('child_id') == record['child_id']):
            correct += 1
        else:
            failed.append({'record_id':record['record_id'], 'http':code, 'response': effective})
    print(f'Deterministic winner correctly stored: {correct}/{a.children} distinct children')
    code, info = json_request(url + '/system/edit-statistics', 'GET', key)
    if code == 200:
        print('Correction/audit totals:', info)
    else:
        print('Statistics unavailable:', code, info)
    print('Append-only E6 test log:', log)
    if failed or correct != a.children:
        print('First mismatches:', failed[:3]); raise SystemExit(1)
    print('PASS: all two-way concurrent synthetic edits resolved using highest logical clock.')


if __name__ == '__main__':
    main()
