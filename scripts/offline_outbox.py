"""NIDH offline tablet outbox (synthetic demonstration only).

Durable SQLite client queue; preserve original Annex B manifest + UUIDv4 record IDs.
No external dependencies. Never sends SMS. Supports offline failure and safe retry.
"""
import argparse
import hashlib
import json
import os
import sqlite3
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(os.environ.get('NIDH_OUTBOX_ROOT', Path(__file__).resolve().parent.parent)).resolve()
DB_PATH = ROOT / 'evidence' / 'm3' / 'tablet_outbox.sqlite3'
LOG_DIR = ROOT / 'evidence' / 'm4' / 'annex_c_logs'


def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def compact(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False)


def db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(DB_PATH), timeout=15)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('PRAGMA synchronous=FULL')
    con.execute('PRAGMA busy_timeout=15000')
    con.execute('''CREATE TABLE IF NOT EXISTS tablet_outbox (
        batch_key TEXT PRIMARY KEY,
        content_sha TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        count_records INTEGER NOT NULL,
        state TEXT NOT NULL DEFAULT 'PENDING',
        enqueued_at TEXT NOT NULL,
        acknowledged_at TEXT,
        last_attempt_at TEXT,
        next_attempt_at TEXT,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        last_http_status INTEGER,
        last_error TEXT
    )''')
    con.commit()
    return con


def append_jsonl(name, entries):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / name).open('a', encoding='utf-8') as stream:
        for entry in entries:
            stream.write(compact(entry) + '\n')
        stream.flush()
        os.fsync(stream.fileno())


def verify_manifest(manifest):
    key = manifest.get('batch_key')
    records = manifest.get('records')
    if not isinstance(key, str) or not key.startswith('SYN-') or not isinstance(records, list) or not 1 <= len(records) <= 500:
        raise ValueError('Manifest requires SYN- batch_key and 1..500 records')
    ids = set()
    for item in records:
        rid = item.get('record_id', '')
        child = item.get('child_id', '')
        if not isinstance(rid, str) or not rid.startswith('SYN-') or uuid.UUID(rid[4:]).version != 4:
            raise ValueError('All vaccination record IDs must be SYN-UUIDv4')
        if not isinstance(child, str) or not child.startswith('SYN-'):
            raise ValueError('Real/non-synthetic child identifiers are forbidden')
        if rid in ids:
            raise ValueError('Duplicate record_id in one manifest')
        ids.add(rid)
    return key, records


def enqueue(path):
    src = Path(path).expanduser().resolve()
    manifest = json.loads(src.read_text(encoding='utf-8'))
    key, records = verify_manifest(manifest)
    payload = compact({'records': records})
    digest = hashlib.sha256(payload.encode('utf-8')).hexdigest()
    with db() as con:
        con.execute('INSERT OR IGNORE INTO tablet_outbox (batch_key,content_sha,payload_json,count_records,enqueued_at) '
                    'VALUES (?,?,?,?,?)', (key, digest, payload, len(records), now()))
        saved = con.execute('SELECT content_sha,state,count_records FROM tablet_outbox WHERE batch_key=?', (key,)).fetchone()
        if saved[0] != digest:
            raise ValueError('Refusing to replace queued batch: same key, different payload')
    print(f'OUTBOX SAVED: {key}, {len(records)} records, state={saved[1]}')
    print(f'Durable local database: {DB_PATH}')
    print('It is safe to close this terminal or disconnect before syncing.')


def backoff_seconds(attempt):
    return min(120, 2 ** min(attempt, 7))


def transmit(url, payload, key, timeout):
    req = Request(url.rstrip('/') + '/batches', data=payload.encode('utf-8'), method='POST', headers={
        'Content-Type': 'application/json', 'Idempotency-Key': key,
    })
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode('utf-8', 'replace')
    except HTTPError as exc:
        return exc.code, exc.read().decode('utf-8', 'replace')


def sync(url, timeout, force=False, limit=100):
    counts = {'ACKNOWLEDGED': 0, 'PENDING': 0, 'NEEDS_REVIEW': 0}
    with db() as con:
        rows = con.execute('SELECT batch_key,payload_json,attempt_count FROM tablet_outbox WHERE state=? '
                           'AND (? OR next_attempt_at IS NULL OR next_attempt_at<=?) ORDER BY enqueued_at LIMIT ?',
                           ('PENDING', 1 if force else 0, now(), limit)).fetchall()
    if not rows:
        print('Nothing eligible to sync. Use status (or --force to bypass retry delay).')
        return 0
    for key, payload, attempts in rows:
        attempt_id = str(uuid.uuid4())
        records = json.loads(payload)['records']
        ts = now()
        # Annex C: sent log is append-only and written BEFORE attempting network transmission.
        append_jsonl('sent.jsonl', ({'sent_at':ts, 'attempt_id':attempt_id, 'batch_key':key,
                                    'record_id':r['record_id'], 'client':'offline_outbox'} for r in records))
        result_code = None
        error_text = None
        try:
            result_code, body = transmit(url, payload, key, timeout)
            if result_code == 202:
                # A 202 is only the API durable-accept boundary, not completed DB processing.
                append_jsonl('ack.jsonl', ({'ack_at':now(), 'attempt_id':attempt_id, 'batch_key':key,
                                          'record_id':r['record_id'], 'http':202,
                                          'client':'offline_outbox'} for r in records))
                state = 'ACKNOWLEDGED'
                print(f'ACKNOWLEDGED: {key} HTTP 202; {len(records)} original record IDs retained')
            elif 400 <= result_code < 500:
                state = 'NEEDS_REVIEW'
                error_text = f'HTTP {result_code}: {body[:300]}'
                print(f'NEEDS_REVIEW: {key} {error_text}')
            else:
                state = 'PENDING'
                error_text = f'HTTP {result_code}: {body[:300]}'
                print(f'RETRY LATER: {key} {error_text}')
        except (URLError, TimeoutError, OSError) as exc:
            state = 'PENDING'
            error_text = f'{type(exc).__name__}: {exc}'[:300]
            print(f'OFFLINE / NETWORK FAILURE: {key} safely retained in local outbox: {error_text}')
        except Exception as exc:
            state = 'PENDING'
            error_text = f'unexpected {type(exc).__name__}: {exc}'[:300]
            print(f'RETRY LATER: {key} {error_text}')
        next_attempt = (datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds(attempts+1))).isoformat(timespec='milliseconds') if state == 'PENDING' else None
        with db() as con:
            con.execute('UPDATE tablet_outbox SET state=?, attempt_count=attempt_count+1, '
                        'last_attempt_at=?, next_attempt_at=?, last_http_status=?, last_error=?, '
                        'acknowledged_at=CASE WHEN ?=? THEN ? ELSE acknowledged_at END '
                        'WHERE batch_key=? AND state=?',
                        (state, now(), next_attempt, result_code, error_text,
                         state, 'ACKNOWLEDGED', now(), key, 'PENDING'))
        counts[state] += 1
    print('SYNC SUMMARY:', counts)
    return 0 if counts['PENDING'] == 0 and counts['NEEDS_REVIEW'] == 0 else 2


def status():
    with db() as con:
        rows = con.execute('SELECT batch_key,state,count_records,attempt_count,last_http_status,COALESCE(last_error,\'\') '
                           'FROM tablet_outbox ORDER BY enqueued_at').fetchall()
    if not rows:
        print('Outbox empty. Enqueue an Annex B manifest first.')
    for key, state, count, attempts, http, err in rows:
        print(f'{state:14s} records={count:3d} attempts={attempts:2d} http={str(http):4s} {key} {err}')
    return 0


def verify(url, timeout):
    with db() as con:
        rows = con.execute("SELECT batch_key,count_records FROM tablet_outbox WHERE state='ACKNOWLEDGED'").fetchall()
    if not rows:
        print('No acknowledged batches to verify.')
        return 0
    result = 0
    for key, count in rows:
        req = Request(url.rstrip('/') + '/batches/' + key)
        try:
            with urlopen(req, timeout=timeout) as resp:
                body = json.load(resp)
            state = body.get('status')
            accounted = body.get('accounted_records')
            print(f'{key}: server={state}, accounted={accounted}/{count}, outcomes={body.get("outcomes")}')
            if state != 'COMPLETED' or accounted != count:
                result = 2
        except Exception as exc:
            print(f'{key}: server status unavailable: {exc}')
            result = 2
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description='Durable local SYNTHETIC tablet outbox for NIDH')
    sub = p.add_subparsers(dest='command', required=True)
    e = sub.add_parser('enqueue', help='Store a generated Annex B manifest in SQLite (no network call)')
    e.add_argument('--manifest', required=True)
    s = sub.add_parser('sync', help='Attempt to send pending batches; failures remain locally queued')
    s.add_argument('--url', default='http://127.0.0.1:8080')
    s.add_argument('--timeout', type=float, default=5)
    s.add_argument('--force', action='store_true', help='Ignore exponential retry delay after connectivity returns')
    s.add_argument('--limit', type=int, default=100)
    sub.add_parser('status', help='Inspect durable outbox state')
    v = sub.add_parser('verify', help='Check completed status on server after an acknowledgement')
    v.add_argument('--url', default='http://127.0.0.1:8080')
    v.add_argument('--timeout', type=float, default=8)
    a = p.parse_args(argv)
    if a.command == 'enqueue':
        enqueue(a.manifest); return 0
    if a.command == 'sync':
        return sync(a.url, a.timeout, a.force, a.limit)
    if a.command == 'status':
        return status()
    return verify(a.url, a.timeout)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, json.JSONDecodeError, FileNotFoundError, sqlite3.DatabaseError) as exc:
        sys.exit(f'ERROR: {exc}')
