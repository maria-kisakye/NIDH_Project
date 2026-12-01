"""Synthetic-only mock caregiver reminder gateway.

Reads transactional outbox written by vaccination workers, logs mock reminder
scheduling events in YugabyteDB and marks outbox rows as MOCK_LOGGED. NEVER
connects to an actual SMS provider. No phone numbers are used.

Prototype assumption: PENTA/OPV/PCV/ROTA doses 1 or 2 lead to a next-dose
reminder scheduled 28 days later. This is not an immunisation clinical schedule.
"""
import logging
import time

import psycopg

from .common import db_connect

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('nidh.reminder_worker')


def process_pending() -> int:
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT event_id, child_id, vaccine_code, next_dose_no, assumed_due_at "
                "FROM caregiver_reminder_outbox WHERE status='PENDING' "
                "ORDER BY created_at LIMIT 100"
            )
            events = cur.fetchall()
        for event_id, child_id, vaccine, next_dose, due_at in events:
            mock_destination = 'SYN-MOCK-CAREGIVER-' + child_id.removeprefix('SYN-')
            message = (
                f'[MOCK ONLY: NOT SENT] Synthetic caregiver reminder scheduled: '
                f'{child_id}, {vaccine} dose {next_dose}, assumed date {due_at.isoformat()}. '
                f'No real contact information used.'
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        'INSERT INTO caregiver_mock_sms_log '
                        '(event_id,mock_destination,message_text,event_type) '
                        "VALUES (%s,%s,%s,'REMINDER_SCHEDULED') ON CONFLICT DO NOTHING",
                        (event_id, mock_destination, message),
                    )
                    cur.execute(
                        "UPDATE caregiver_reminder_outbox SET status='MOCK_LOGGED', "
                        'mock_logged_at=COALESCE(mock_logged_at,NOW()) '
                        "WHERE event_id=%s AND status='PENDING'",
                        (event_id,),
                    )
                conn.commit()
                log.info('Mock-only reminder logged (no SMS transmitted): %s', event_id)
            except (psycopg.errors.SerializationFailure, psycopg.errors.DeadlockDetected):
                conn.rollback()
                log.warning('Retrying after DB concurrency conflict: %s', event_id)
        return len(events)


def main():
    log.info('Starting MOCK caregiver reminder logger; no SMS will be sent')
    while True:
        try:
            count = process_pending()
            time.sleep(0.5 if count >= 100 else 2.0)
        except Exception:
            log.exception('Mock reminder logging failed; will retry')
            time.sleep(3)


if __name__ == '__main__':
    main()
