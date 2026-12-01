"""Manual-ack consumers: one independently stoppable process per logical partition."""
import hashlib
import json
import logging
import os
import time
from datetime import datetime

import pika
import psycopg

from .common import db_connect, rabbit_connect

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("nidh.worker")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "vaccination.p0")
VALID_VACCINES = {"BCG", "OPV", "PENTA", "PCV", "ROTA", "IPV", "MCV"}


def validate(record):
    for field in ("record_id", "child_id", "facility_id"):
        if not isinstance(record.get(field), str) or not record[field].startswith("SYN-"):
            return f"{field} must start with SYN-"
    if not isinstance(record.get("district"), str) or not record["district"].strip():
        return "District missing"
    if record.get("vaccine_code") not in VALID_VACCINES:
        return "Unknown vaccine_code"
    if not isinstance(record.get("dose_no"), int) or record["dose_no"] < 1 or record["dose_no"] > 3:
        return "dose_no outside 1..3"
    try:
        datetime.fromisoformat(record["administered_at"].replace("Z", "+00:00"))
    except (ValueError, TypeError, KeyError):
        return "Invalid administered_at timestamp"
    return None


def record_outcome(cur, key, record_id, outcome, reason=None):
    cur.execute(
        "INSERT INTO batch_outcomes(batch_key,record_id,outcome,reason) VALUES (%s,%s,%s,%s) "
        "ON CONFLICT DO NOTHING", (key, record_id, outcome, reason),
    )


def handle_one(conn, key, record):
    record_id = record["record_id"]
    sha = hashlib.sha256(json.dumps(record, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    reason = validate(record)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM batch_outcomes WHERE batch_key=%s AND record_id=%s", (key, record_id))
        if cur.fetchone():
            return
        if reason:
            cur.execute(
                "INSERT INTO rejected_records(batch_key,record_id,reason,payload_json) "
                "VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (key, record_id, reason, json.dumps(record)),
            )
            record_outcome(cur, key, record_id, "rejected", reason)
            return
        cur.execute(
            "INSERT INTO vaccinations(record_id,child_id,facility_id,district,vaccine_code,dose_no,administered_at,payload_sha,"
            "batch_no,device_id,device_ts,payload_bytes) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING record_id",
            (record_id, record["child_id"], record["facility_id"], record["district"],
             record["vaccine_code"], record["dose_no"], record["administered_at"], sha,
             record.get("batch_no"), record.get("device_id"), record.get("device_ts"),
             len(json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))),
        )
        inserted = cur.fetchone()
        if inserted:
            cur.execute(
                "INSERT INTO district_coverage(district,total_records) VALUES (%s,1) "
                "ON CONFLICT (district) DO UPDATE SET "
                "total_records=district_coverage.total_records+1, updated_at=now()",
                (record["district"],),
            )
            record_outcome(cur, key, record_id, "stored")
            # LOCAL MOCK reminder trigger: same database transaction as the
            # vaccination insert. The 28-day interval is a test assumption,
            # not a clinical immunisation schedule. Never send a real SMS.
            if record["vaccine_code"] in {"PENTA", "OPV", "PCV", "ROTA"} and record["dose_no"] in (1, 2):
                cur.execute(
                    "INSERT INTO caregiver_reminder_outbox "
                    "(event_id,vaccination_record_id,child_id,vaccine_code,next_dose_no,assumed_due_at) "
                    "VALUES (%s,%s,%s,%s,%s,(%s::timestamptz + INTERVAL '28 days')) "
                    "ON CONFLICT DO NOTHING",
                    (
                        "SYN-REM-" + record_id.removeprefix("SYN-"),
                        record_id,
                        record["child_id"],
                        record["vaccine_code"],
                        record["dose_no"] + 1,
                        record["administered_at"],
                    ),
                )
        else:
            cur.execute("SELECT payload_sha FROM vaccinations WHERE record_id=%s", (record_id,))
            prior = cur.fetchone()
            if prior is not None and prior[0] == sha:
                record_outcome(cur, key, record_id, "duplicate")
            else:
                record_outcome(cur, key, record_id, "conflict", "record ID reused or child/dose already exists")


def update_ledger(conn, key):
    with conn.cursor() as cur:
        cur.execute("SELECT expected_records FROM batch_ledger WHERE batch_key=%s", (key,))
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("Batch ledger entry missing")
        cur.execute("SELECT COUNT(*) FROM batch_outcomes WHERE batch_key=%s", (key,))
        accounted = cur.fetchone()[0]
        done = accounted == row[0]
        cur.execute(
            "UPDATE batch_ledger SET status=%s, completed_at=CASE WHEN %s THEN COALESCE(completed_at,now()) ELSE completed_at END "
            "WHERE batch_key=%s", ("COMPLETED" if done else "PROCESSING", done, key),
        )
    return accounted, row[0]


def process_message(body):
    payload = json.loads(body)
    key = payload["batch_key"]
    # Reuse a DB connection across the whole batch, but commit each record.
    # This reduces connection overhead while preserving progress across redelivery.
    with db_connect() as conn:
        for record in payload["records"]:
            for attempt in range(4):
                try:
                    handle_one(conn, key, record)
                    conn.commit()
                    break
                except (psycopg.errors.SerializationFailure, psycopg.errors.DeadlockDetected):
                    conn.rollback()
                    if attempt == 3:
                        raise
                    time.sleep(0.1 * (attempt + 1))
        result = update_ledger(conn, key)
        conn.commit()
    return key, result


def serve():
    while True:
        conn = None
        try:
            conn = rabbit_connect()
            ch = conn.channel()
            ch.basic_qos(prefetch_count=1)
            log.info("Worker ready: queue=%s", QUEUE_NAME)

            def callback(channel, method, props, body):
                try:
                    key, (done, total) = process_message(body)
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    log.info("Processed batch=%s accounted=%d/%d", key, done, total)
                except Exception:
                    log.exception("Processing failed; returning message for later retry")
                    try:
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                    except Exception:
                        pass
                    time.sleep(1)

            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=callback, auto_ack=False)
            ch.start_consuming()
        except Exception:
            log.exception("Worker connection failed; retrying")
            time.sleep(3)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


if __name__ == "__main__":
    serve()
