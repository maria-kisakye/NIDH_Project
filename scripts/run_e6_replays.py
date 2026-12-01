"""NIDH E6 duplicate replay + Annex C scoped reconciliation (synthetic only).

Requires the existing scripts/annex_b_client.py, current Docker Compose cluster,
and append-only evidence/m4/annex_c_logs/{sent,ack}.jsonl. Standard library only.

The script does NOT mutate database schema, Docker services, or existing manifests.
It submits batches through the public HTTP gateway and independently reads YugabyteDB
via ysqlsh to compare actual persisted IDs against the generator logs.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
CLIENT = ROOT / 'scripts' / 'annex_b_client.py'
MANIFEST_DIR = ROOT / 'evidence' / 'm4' / 'annex_b_manifests'
LOG_DIR = ROOT / 'evidence' / 'm4' / 'annex_c_logs'
EVIDENCE = ROOT / 'evidence' / 'm4' / 'e6'
FULL_SEEDS = list(range(7100, 7200))
FULL_REPEAT = [7100, 7133, 7166]  # exactly 3 of 100 batches replayed once
FULL_BIG = 7203                   # disjoint child-id pool from quick/full and existing runs
SMOKE_SEEDS = [6800, 6801, 6802]
SMOKE_REPEAT = [6800]


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def batch_key(seed: int, count: int, k: int) -> str:
    return f'SYN-ANNEXB-K{k}-S{seed}-N{count}'


def manifest_path(seed: int, count: int, k: int) -> Path:
    return MANIFEST_DIR / (batch_key(seed, count, k) + '.json')


def launch_client(seed: int, count: int, k: int, url: str) -> str:
    cmd = [sys.executable, str(CLIENT), '--count', str(count), '--seed', str(seed),
           '--k', str(k), '--url', url, '--timeout', '45']
    proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                          encoding='utf-8', errors='replace', timeout=130)
    output = proc.stdout + ('\n' + proc.stderr if proc.stderr else '')
    if proc.returncode != 0 or 'POST HTTP 202' not in output:
        raise RuntimeError(f'Batch seed={seed}, count={count} failed:\n{output[-2500:]}')
    return output


def batch_status(key: str, url: str) -> dict:
    import urllib.parse
    req_url = url.rstrip('/') + '/batches/' + urllib.parse.quote(key, safe='')
    with urlopen(req_url, timeout=12) as resp:
        return json.load(resp)


def verify_batch_status(key: str, count: int, url: str, wait_seconds: int = 180) -> dict:
    deadline = time.monotonic() + wait_seconds
    last = {}
    while time.monotonic() < deadline:
        try:
            last = batch_status(key, url)
            if last.get('status') == 'COMPLETED' and last.get('accounted_records') == count:
                if last.get('outcomes', {}).get('stored') != count:
                    raise RuntimeError(f'Batch {key} completed but not all stored: {last}')
                return last
        except (URLError, TimeoutError, HTTPError, OSError):
            pass
        time.sleep(1)
    raise RuntimeError(f'Batch {key} did not COMPLETE with {count} stored rows. Last: {last}')


def iter_log(path: Path):
    if not path.is_file():
        raise RuntimeError(f'Expected append-only generator log missing: {path}')
    with path.open('r', encoding='utf-8') as stream:
        for number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                raise RuntimeError(f'Invalid JSONL: {path.name} line {number}: {exc}') from exc


def get_db_rows(keys: list[str]) -> list[dict]:
    # All keys come from our fixed numeric test seeds; quote defensively regardless.
    sql_keys = ','.join("'" + key.replace("'", "''") + "'" for key in keys)
    query = ("COPY (SELECT o.batch_key,o.record_id,o.outcome,"
             "v.child_id,v.vaccine_code,v.dose_no,l.status "
             "FROM batch_outcomes AS o "
             "JOIN batch_ledger AS l ON l.batch_key=o.batch_key "
             "LEFT JOIN vaccinations AS v ON v.record_id=o.record_id "
             f"WHERE o.batch_key IN ({sql_keys})) "
             "TO STDOUT WITH (FORMAT csv, HEADER true)")
    cmd = ['docker', 'compose', '-f', 'compose.yaml', '-f', 'compose.yugabyte.yaml',
           'exec', '-T', 'yb1', 'bin/ysqlsh', '-h', 'yb1', '-U', 'yugabyte',
           '-d', 'yugabyte', '-v', 'ON_ERROR_STOP=1', '-c', query]
    proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                          encoding='utf-8', errors='replace', timeout=90)
    if proc.returncode != 0:
        raise RuntimeError(f'Independent YugabyteDB query failed: {proc.stderr[-2500:]}')
    data = list(csv.DictReader(io.StringIO(proc.stdout)))
    if not data or 'batch_key' not in data[0]:
        raise RuntimeError(f'Unexpected database CSV output: {proc.stdout[:500]!r}; {proc.stderr[:250]}')
    return data


def reconcile(seeds: list[int], big_seed: int | None, count: int, k: int) -> dict:
    manifest_info: dict[str, list[dict]] = {}
    for seed in seeds:
        path = manifest_path(seed, count, k)
        if not path.exists():
            raise RuntimeError(f'Missing test manifest {path}')
        batch = json.loads(path.read_text(encoding='utf-8'))
        key = batch['batch_key']
        manifest_info[key] = batch['records']
    if big_seed is not None:
        path = manifest_path(big_seed, 500, k)
        if not path.exists():
            raise RuntimeError(f'Missing 500-record manifest {path}')
        batch = json.loads(path.read_text(encoding='utf-8'))
        manifest_info[batch['batch_key']] = batch['records']
    keys = set(manifest_info)
    expected_ids = {r['record_id'] for rows in manifest_info.values() for r in rows}
    if sum(map(len, manifest_info.values())) != len(expected_ids):
        raise RuntimeError('Test manifests contain duplicate record IDs before querying the database')
    sent_records = [row for row in iter_log(LOG_DIR / 'sent.jsonl') if row.get('batch_key') in keys]
    ack_records = [row for row in iter_log(LOG_DIR / 'ack.jsonl') if row.get('batch_key') in keys]
    sent_ids = {r['record_id'] for r in sent_records}
    ack_ids = {r['record_id'] for r in ack_records}
    db_rows = get_db_rows(sorted(keys))
    stored_rows = [r for r in db_rows if r['outcome'] == 'stored' and r['child_id']]
    stored_ids = {r['record_id'] for r in stored_rows}
    failed = [r for r in db_rows if r['outcome'] != 'stored' or r['status'] != 'COMPLETED' or not r['child_id']]
    duplicate_ids = {rid: number for rid, number in Counter(r['record_id'] for r in stored_rows).items() if number > 1}
    logical = Counter((r['child_id'], r['vaccine_code'], r['dose_no']) for r in stored_rows)
    duplicate_logical = {str(k): v for k, v in logical.items() if v > 1}
    per_batch = Counter(r['batch_key'] for r in stored_rows)
    wrong_counts = {key: {'expected':len(records), 'actual':per_batch[key]}
                    for key, records in manifest_info.items() if per_batch[key] != len(records)}
    report = {
        'tested_at_utc': timestamp(),
        'scope': 'ONLY the synthetic E6 test manifests named in this report; legacy smoke-test rows excluded',
        'batch_keys': sorted(keys),
        'unique_batches': len(keys),
        'expected_records': len(expected_ids),
        'sent_log_entries_in_scope': len(sent_records),
        'ack_log_entries_in_scope': len(ack_records),
        'unique_sent_ids': len(sent_ids),
        'unique_acknowledged_ids': len(ack_ids),
        'unique_stored_ids': len(stored_ids),
        'lost_acknowledged_ids': sorted(ack_ids - stored_ids),
        'phantom_stored_ids': sorted(stored_ids - sent_ids),
        'missing_expected_ids': sorted(expected_ids - stored_ids),
        'stored_ids_outside_manifest': sorted(stored_ids - expected_ids),
        'duplicate_record_ids': duplicate_ids,
        'duplicate_logical_keys': duplicate_logical,
        'wrong_per_batch_counts': wrong_counts,
        'nonstored_or_noncompleted_outcomes': failed[:20],
        'pass': (bool(ack_ids) and ack_ids == expected_ids and sent_ids == expected_ids
                 and stored_ids == expected_ids and not wrong_counts and not failed
                 and not duplicate_ids and not duplicate_logical),
    }
    return report


def main():
    p = argparse.ArgumentParser(description='NIDH E6 replay exercise with scoped Annex C YSQL reconciliation')
    p.add_argument('--mode', choices=['quick', 'full', 'audit-only'], default='quick')
    p.add_argument('--url', default='http://127.0.0.1:8080')
    p.add_argument('--k', type=int, default=20, choices=[20, 10, 5, 2, 1])
    args = p.parse_args()
    if not CLIENT.is_file():
        p.error(f'Existing Annex B client missing: {CLIENT}')
    if args.mode == 'quick':
        seeds, repeat, big = SMOKE_SEEDS, SMOKE_REPEAT, None
    else:
        seeds, repeat, big = FULL_SEEDS, FULL_REPEAT, FULL_BIG
    print(f'E6 mode={args.mode}; distinct batches={len(seeds) + int(big is not None)}; gateway={args.url}', flush=True)
    if args.mode != 'audit-only':
        for number, seed in enumerate(seeds, start=1):
            launch_client(seed, 10, args.k, args.url)
            if number % 10 == 0 or number == len(seeds):
                print(f'Submitted and acknowledged {number}/{len(seeds)} unique 10-record batches', flush=True)
        print(f'Replaying {len(repeat)} of {len(seeds)} batches once each...', flush=True)
        for seed in repeat:
            output = launch_client(seed, 10, args.k, args.url)
            if "'replayed': True" not in output:
                raise RuntimeError(f'Did not observe expected replay acknowledgement for seed {seed}: {output[-900:]}')
        if big is not None:
            print('Sending one 500-record batch, followed by THREE additional identical replays...', flush=True)
            launch_client(big, 500, args.k, args.url)
            for attempt in range(1, 4):
                output = launch_client(big, 500, args.k, args.url)
                if "'replayed': True" not in output:
                    raise RuntimeError(f'500-record replay #{attempt} not acknowledged as replay: {output[-900:]}')
                print(f'  500-record batch replay {attempt}/3 acknowledged', flush=True)
    print('Checking batch completion before independent database comparison...', flush=True)
    for index, seed in enumerate(seeds, 1):
        verify_batch_status(batch_key(seed, 10, args.k), 10, args.url)
        if index % 20 == 0 or index == len(seeds):
            print(f'  Verified {index}/{len(seeds)} completed small batches', flush=True)
    if big is not None:
        verify_batch_status(batch_key(big, 500, args.k), 500, args.url)
        print('  Verified 500/500 stored for large replay batch', flush=True)
    report = reconcile(seeds, big, 10, args.k)
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / ('reconciliation_' + ('quick' if args.mode == 'quick' else 'full') + '.json')
    path.write_text(json.dumps(report, indent=2), encoding='utf-8')
    print('Annex C / E6 independent reconciliation:')
    print(json.dumps({key: val for key,val in report.items() if key in (
        'unique_batches','expected_records','sent_log_entries_in_scope',
        'ack_log_entries_in_scope','unique_sent_ids','unique_acknowledged_ids',
        'unique_stored_ids','lost_acknowledged_ids','phantom_stored_ids',
        'missing_expected_ids','duplicate_record_ids','duplicate_logical_keys',
        'wrong_per_batch_counts','pass')}, indent=2))
    print('Saved report:', path)
    if not report['pass']:
        raise SystemExit('FAIL: reconciliation discrepancies require investigation; do not claim E6/Annex C pass')
    print('PASS: ' + ('QUICK smoke check; full E6 replay remains required' if args.mode == 'quick' else 'full E6 replay and scoped Annex C reconciliation') + ' (no faults injected).')


if __name__ == '__main__':
    try:
        main()
    except (RuntimeError, subprocess.TimeoutExpired, OSError, ValueError) as exc:
        sys.exit(f'ERROR: {exc}')
