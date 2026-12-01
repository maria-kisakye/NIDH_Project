"""Independent lower-priority sensor consumer; quarantines invalid readings, logs mock alerts."""
import json
import logging
import math
import time
from datetime import datetime

import psycopg

from .common import db_connect, rabbit_connect

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("nidh.sensor_worker")
SENSOR_QUEUE = "sensor.telemetry"
TEMP_MIN_C = 2.0  # ASSUMED example cold-chain threshold; not given in exam
TEMP_MAX_C = 8.0


def validate(reading):
    for name in ("reading_id", "sensor_id", "facility_id"):
        if not isinstance(reading.get(name), str) or not reading[name].startswith("SYN-"):
            return f"{name} must start with SYN-"
    try:
        dt = datetime.fromisoformat(reading["ts"].replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return "ts must have time zone"
    except (ValueError, TypeError, KeyError, AttributeError):
        return "Invalid sensor timestamp"
    t = reading.get("temp_c")
    if isinstance(t, bool) or not isinstance(t, (int, float)) or not math.isfinite(t):
        return "Invalid temperature"
    if not -40.0 <= t <= 50.0:
        return "Temperature outside physically plausible demo range"
    return None


def handle_one(conn, key, reading):
    rid = reading["reading_id"]
    reason = validate(reading)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM sensor_batch_outcomes WHERE batch_key=%s AND reading_id=%s", (key, rid))
        if cur.fetchone():
            return
        if reason:
            cur.execute("INSERT INTO sensor_rejections(batch_key,reading_id,reason,payload_json) "
                        "VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (key, rid, reason, json.dumps(reading)))
            cur.execute("INSERT INTO sensor_batch_outcomes(batch_key,reading_id,outcome,reason) "
                        "VALUES (%s,%s,'rejected',%s) ON CONFLICT DO NOTHING", (key, rid, reason))
            return

        cur.execute("INSERT INTO sensor_readings(reading_id,sensor_id,facility_id,reading_ts,temp_c) "
                    "VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING reading_id",
                    (rid, reading["sensor_id"], reading["facility_id"], reading["ts"], reading["temp_c"]))
        inserted = cur.fetchone() is not None
        if inserted:
            if reading["temp_c"] < TEMP_MIN_C or reading["temp_c"] > TEMP_MAX_C:
                reason = f"Temperature outside assumed {TEMP_MIN_C:g}-{TEMP_MAX_C:g} C demo range"
                cur.execute("INSERT INTO sensor_alerts(reading_id,sensor_id,facility_id,temp_c,reason) "
                            "VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                            (rid, reading["sensor_id"], reading["facility_id"], reading["temp_c"], reason))
            outcome = "stored"
        else:
            outcome = "duplicate"
        cur.execute("INSERT INTO sensor_batch_outcomes(batch_key,reading_id,outcome) "
                    "VALUES (%s,%s,%s) ON CONFLICT DO NOTHING", (key, rid, outcome))


def process(body):
    msg = json.loads(body)
    key, readings = msg["batch_key"], msg["readings"]
    with db_connect() as conn:
        for reading in readings:
            for attempt in range(4):
                try:
                    handle_one(conn, key, reading)
                    conn.commit()
                    break
                except (psycopg.errors.SerializationFailure, psycopg.errors.DeadlockDetected):
                    conn.rollback()
                    if attempt == 3:
                        raise
                    time.sleep(.1 * (attempt + 1))
        with conn.cursor() as cur:
            cur.execute("SELECT expected_records FROM sensor_batch_ledger WHERE batch_key=%s", (key,))
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("Missing sensor ledger row")
            cur.execute("SELECT COUNT(*) FROM sensor_batch_outcomes WHERE batch_key=%s", (key,))
            count = cur.fetchone()[0]
            done = count == row[0]
            cur.execute("UPDATE sensor_batch_ledger SET status=%s, "
                        "completed_at=CASE WHEN %s THEN COALESCE(completed_at,now()) ELSE completed_at END "
                        "WHERE batch_key=%s", ("COMPLETED" if done else "PROCESSING", done, key))
        conn.commit()
    return key, count, row[0]


def main():
    while True:
        connection = None
        try:
            connection = rabbit_connect()
            channel = connection.channel()
            channel.basic_qos(prefetch_count=1)
            log.info("Dedicated sensor worker consuming %s", SENSOR_QUEUE)
            def on_message(channel, method, properties, body):
                try:
                    key, count, total = process(body)
                    channel.basic_ack(method.delivery_tag)
                    log.info("Sensor batch %s accounted %d/%d", key, count, total)
                except Exception:
                    log.exception("Sensor batch failed; requeueing")
                    channel.basic_nack(method.delivery_tag, requeue=True)
                    time.sleep(1)
            channel.basic_consume(queue=SENSOR_QUEUE, on_message_callback=on_message, auto_ack=False)
            channel.start_consuming()
        except Exception:
            log.exception("Sensor worker disconnected; retrying")
            time.sleep(3)
        finally:
            if connection:
                try:
                    connection.close()
                except Exception:
                    pass

if __name__ == "__main__":
    main()
