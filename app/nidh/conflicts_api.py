"""Synthetic vaccination correction overlay + deterministic concurrent-edit winner.

Original vaccination rows and scheduled reminders remain unchanged. Edit key required.
Winner is max(logical_clock, edit_id) regardless of request arrival order.
Every distinct edit attempt is durably audited with its immediate result.
"""
from __future__ import annotations

import hmac
import logging
import os
import re
import time

import psycopg
from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field

from .common import db_connect

logger = logging.getLogger('nidh.conflicts')
router = APIRouter(tags=['Synthetic concurrent edits'])


class EditRequest(BaseModel):
    edit_id: str = Field(pattern=r'^SYN-EDIT-[a-zA-Z0-9-]{8,80}$')
    logical_clock: int = Field(ge=0, le=10**12)
    batch_no: str = Field(min_length=5, max_length=128, pattern=r'^SYN-[a-zA-Z0-9-]+$')


def require_mock_editor(provided: str | None):
    expected = os.getenv('NIDH_EDITOR_KEY', '')
    if len(expected) < 32:
        raise HTTPException(503, 'Mock editor identity is not configured')
    if not provided or not hmac.compare_digest(expected, provided):
        raise HTTPException(401, 'Valid mock editor key required')


def _read_current(cur, record_id):
    cur.execute(
        "SELECT record_id,logical_clock,edit_id,batch_no FROM vaccination_edit_current "
        "WHERE record_id=%s", (record_id,)
    )
    row = cur.fetchone()
    return None if row is None else {
        'record_id':row[0], 'logical_clock':row[1],
        'winning_edit_id':row[2], 'effective_batch_no':row[3]
    }


@router.post('/vaccinations/{record_id}/edits', status_code=200)
def create_edit(record_id: str, item: EditRequest,
                x_nidh_editor_key: str | None = Header(default=None, alias='X-NIDH-Editor-Key')):
    require_mock_editor(x_nidh_editor_key)
    if not re.fullmatch(r'SYN-[0-9a-fA-F-]{36}', record_id):
        raise HTTPException(400, 'Expected SYN-UUID vaccination record_id')
    for attempt in range(10):
        try:
            with db_connect() as conn:
                with conn.cursor() as cur:
                    cur.execute('SELECT 1 FROM vaccinations WHERE record_id=%s', (record_id,))
                    if cur.fetchone() is None:
                        raise HTTPException(404, 'Vaccination record not found; upload base batch first')
                    # Idempotency of the *edit* ID, independent of the vaccination ID.
                    cur.execute(
                        'INSERT INTO vaccination_edit_events '
                        '(edit_id,record_id,logical_clock,requested_batch_no,result) '
                        'VALUES (%s,%s,%s,%s,%s) '
                        'ON CONFLICT DO NOTHING RETURNING edit_id',
                        (item.edit_id, record_id, item.logical_clock, item.batch_no, 'PENDING')
                    )
                    new_event = cur.fetchone() is not None
                    if not new_event:
                        cur.execute(
                            'SELECT record_id,logical_clock,requested_batch_no,result '
                            'FROM vaccination_edit_events WHERE edit_id=%s', (item.edit_id,)
                        )
                        old = cur.fetchone()
                        if old is None:
                            raise RuntimeError('Edit idempotency record missing')
                        if (old[0], old[1], old[2]) != (record_id, item.logical_clock, item.batch_no):
                            raise HTTPException(409, 'Edit ID reused for different contents')
                        current = _read_current(cur, record_id)
                        return {'edit_id': item.edit_id, 'replayed': True,
                                'original_outcome': old[3], 'current': current}
                    # YSQL atomic conditional UPSERT. A higher logical clock wins;
                    # edit_id breaks ties deterministically. Concurrent failures retry.
                    cur.execute(
                        'INSERT INTO vaccination_edit_current '
                        '(record_id,logical_clock,edit_id,batch_no) '
                        'VALUES (%s,%s,%s,%s) '
                        'ON CONFLICT (record_id) DO UPDATE SET '
                        'logical_clock=EXCLUDED.logical_clock, '
                        'edit_id=EXCLUDED.edit_id, '
                        'batch_no=EXCLUDED.batch_no, updated_at=now() '
                        'WHERE (vaccination_edit_current.logical_clock,vaccination_edit_current.edit_id) '
                        '< (EXCLUDED.logical_clock, EXCLUDED.edit_id) '
                        'RETURNING edit_id',
                        (record_id, item.logical_clock, item.edit_id, item.batch_no)
                    )
                    applied = cur.fetchone() is not None
                    outcome = 'APPLIED' if applied else 'SUPERSEDED'
                    cur.execute('UPDATE vaccination_edit_events SET result=%s WHERE edit_id=%s',
                                (outcome, item.edit_id))
                    current = _read_current(cur, record_id)
                # db_connect() context commits both audit and winning correction atomically.
            return {'edit_id': item.edit_id, 'replayed': False,
                    'original_outcome': outcome, 'current': current}
        except HTTPException:
            raise
        except (psycopg.errors.SerializationFailure, psycopg.errors.DeadlockDetected,
                psycopg.errors.UniqueViolation) as exc:
            logger.warning('Retrying concurrent-edit transaction, attempt=%d sqlstate=%s',
                           attempt + 1, getattr(exc, 'sqlstate', '?'))
            if attempt == 9:
                raise HTTPException(503, 'Conflict retry limit reached; retry same edit ID') from exc
            time.sleep(min(0.6, 0.03 * (attempt + 1)))
        except Exception as exc:
            logger.exception('Concurrent-edit database operation failed')
            raise HTTPException(503, 'Concurrent edit database unavailable') from exc


@router.get('/vaccinations/{record_id}/effective')
def effective_vaccination(record_id: str,
                          x_nidh_editor_key: str | None = Header(default=None, alias='X-NIDH-Editor-Key')):
    require_mock_editor(x_nidh_editor_key)
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    'SELECT v.record_id,v.child_id,v.vaccine_code,v.dose_no,v.batch_no,'
                    'c.batch_no,c.logical_clock,c.edit_id '
                    'FROM vaccinations v LEFT JOIN vaccination_edit_current c '
                    'ON v.record_id=c.record_id WHERE v.record_id=%s', (record_id,)
                )
                row = cur.fetchone()
        if row is None:
            raise HTTPException(404, 'Unknown vaccination')
        return {'record_id':row[0], 'child_id':row[1], 'vaccine_code':row[2],
                'dose_no':row[3], 'original_batch_no':row[4],
                'effective_batch_no':row[5] if row[5] is not None else row[4],
                'winning_logical_clock':row[6], 'winning_edit_id':row[7],
                'source': 'CORRECTION_OVERLAY' if row[5] is not None else 'IMMUTABLE_ORIGINAL'}
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception('Effective vaccination read failed')
        raise HTTPException(503, 'Database unavailable') from exc


@router.get('/system/edit-statistics')
def edit_statistics(x_nidh_editor_key: str | None = Header(default=None, alias='X-NIDH-Editor-Key')):
    require_mock_editor(x_nidh_editor_key)
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT COUNT(*) FROM vaccination_edit_current')
            current = cur.fetchone()[0]
            cur.execute('SELECT result,COUNT(*) FROM vaccination_edit_events GROUP BY result ORDER BY result')
            outcomes = dict(cur.fetchall())
    return {'corrected_records':current, 'attempt_outcomes':outcomes,
            'policy':'MAX(logical_clock,edit_id); immutable original + audited correction overlay'}
