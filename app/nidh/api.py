"""Batch ingestion: HTTP 202 only after a replicated quorum-queue publisher confirm."""
import base64
import hashlib
import json
import logging
import os
import re
import threading
from collections import Counter
from urllib.request import Request, urlopen

import pika
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from .common import QUEUES, db_connect, rabbit_connect

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("nidh.api")
app = FastAPI(title="NIDH synthetic vaccination ingestion", version="0.1")
_publish_lock = threading.Lock()
_publisher = {"conn": None, "channel": None}


class Vaccination(BaseModel):
    record_id: str
    child_id: str
    facility_id: str
    district: str
    vaccine_code: str
    dose_no: int
    administered_at: str
    batch_no: str | None = None
    device_id: str | None = None
    device_ts: str | None = None
    padding: str | None = None


class Batch(BaseModel):
    records: list[Vaccination] = Field(min_length=1, max_length=500)


def _get_channel():
    conn = _publisher["conn"]
    ch = _publisher["channel"]
    if conn is None or conn.is_closed or ch is None or ch.is_closed:
        conn = rabbit_connect()
        ch = conn.channel()
        ch.confirm_delivery()  # blocking publish succeeds only after broker confirmation
        _publisher.update(conn=conn, channel=ch)
    return ch


def _publish(envelope: dict, queue: str):
    body = json.dumps(envelope, separators=(",", ":")).encode()
    last_exc = None
    # A publication may have succeeded even when its confirm was lost. Replay is safe
    # because consumer outcomes and vaccination IDs are idempotent.
    with _publish_lock:
        for _ in range(3):
            try:
                ch = _get_channel()
                ch.basic_publish(
                    exchange="", routing_key=queue, body=body, mandatory=True,
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                        message_id=envelope["batch_key"],
                    ),
                )

                return
            except (pika.exceptions.AMQPError, RuntimeError) as exc:
                last_exc = exc
                try:
                    if _publisher["conn"] is not None:
                        _publisher["conn"].close()
                except Exception:
                    pass
                _publisher.update(conn=None, channel=None)
        raise RuntimeError(f"No confirmed durable publication: {last_exc}")


@app.post("/batches", status_code=202)
def submit_batch(batch: Batch, idempotency_key: str = Header(..., alias="Idempotency-Key")):
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", idempotency_key):
        raise HTTPException(400, "Idempotency-Key must be 1-128 safe characters")
    records = [item.model_dump(mode="json", exclude_none=True) for item in batch.records]
    ids = [record["record_id"] for record in records]
    if len(set(ids)) != len(ids):
        raise HTTPException(400, "Duplicate record_id values within one batch")
    if not all(i.startswith("SYN-") for i in ids):
        raise HTTPException(400, "Synthetic record IDs must start with SYN-")
    payload_sha = hashlib.sha256(json.dumps(records, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO batch_ledger(batch_key,content_sha,expected_records) "
                    "VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                    (idempotency_key, payload_sha, len(records)),
                )
                cur.execute("SELECT content_sha,status FROM batch_ledger WHERE batch_key=%s", (idempotency_key,))
                row = cur.fetchone()
        if row is None:
            raise RuntimeError("Ledger entry was not readable")
    except Exception as exc:
        log.exception("Ledger unavailable")
        raise HTTPException(503, "Database ledger unavailable") from exc
    if row[0] != payload_sha:
        raise HTTPException(409, "Idempotency-Key reused with different records")
    if row[1] == "COMPLETED":
        return {"batch_key": idempotency_key, "status": "COMPLETED", "replayed": True,
                "durability": "previously confirmed and processed", "status_url": f"/batches/{idempotency_key}"}
    part = int(hashlib.sha256(idempotency_key.encode()).hexdigest(), 16) % 3
    try:
        _publish({"batch_key": idempotency_key, "records": records}, QUEUES[part])
    except Exception as exc:
        log.exception("Queue confirmation failed")
        raise HTTPException(503, "No durable queue confirmation; safely retry with same key") from exc
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE batch_ledger SET queued_at=COALESCE(queued_at,now()), "
                    "status=CASE WHEN status='PENDING' THEN 'QUEUED' ELSE status END "
                    "WHERE batch_key=%s", (idempotency_key,)
                )
    except Exception:
        # Queue has already confirmed. Consumer may update status; do NOT imply no ack.
        log.warning("Post-confirm ledger update failed; durable queue confirm already obtained", exc_info=True)
    return {"batch_key": idempotency_key, "status": "ACCEPTED", "queue": QUEUES[part],
            "count": len(records), "durability": "RabbitMQ quorum queue publisher-confirmed",
            "status_url": f"/batches/{idempotency_key}"}


@app.get("/batches/{batch_key}")
def batch_status(batch_key: str):
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT status,expected_records,created_at,queued_at,completed_at FROM batch_ledger WHERE batch_key=%s", (batch_key,))
                row = cur.fetchone()
                if row is None:
                    raise HTTPException(404, "Unknown batch key")
                cur.execute("SELECT outcome,count(*) FROM batch_outcomes WHERE batch_key=%s GROUP BY outcome", (batch_key,))
                counts = dict(cur.fetchall())
        return {"batch_key": batch_key, "status": row[0], "expected_records": row[1],
                "accounted_records": sum(counts.values()), "outcomes": counts,
                "created_at": row[2], "queued_at": row[3], "completed_at": row[4]}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(503, "Database unavailable") from exc


@app.get("/coverage")
def coverage(district: str | None = Query(default=None)):
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                if district:
                    cur.execute("SELECT district,total_records,updated_at FROM district_coverage WHERE district=%s", (district,))
                else:
                    cur.execute("SELECT district,total_records,updated_at FROM district_coverage ORDER BY district")
                rows = cur.fetchall()
        return {"districts": [{"district": r[0], "vaccinations": r[1], "updated_at": r[2]}
                              for r in rows]}
    except Exception as exc:
        raise HTTPException(503, "Database unavailable") from exc


def _queue_depths():
    result = {}
    auth = base64.b64encode(f'{os.environ["RABBIT_USER"]}:{os.environ["RABBIT_PASS"]}'.encode()).decode()
    for q in QUEUES:
        try:
            request = Request(f"http://rabbit1:15672/api/queues/%2F/{q}", headers={"Authorization": f"Basic {auth}"})
            with urlopen(request, timeout=3) as resp:
                body = json.load(resp)
            result[q] = {"ready": body.get("messages_ready", 0), "unacked": body.get("messages_unacknowledged", 0)}
        except Exception:
            result[q] = {"error": "RabbitMQ metrics unavailable"}
    return result


@app.get("/metrics")
def metrics():
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM vaccinations")
                stored = cur.fetchone()[0]
                cur.execute("SELECT outcome,count(*) FROM batch_outcomes GROUP BY outcome")
                outcomes = dict(cur.fetchall())
        return {"stored_vaccinations": stored, "outcomes": outcomes, "queue_depths": _queue_depths()}
    except Exception as exc:
        raise HTTPException(503, "Metrics unavailable") from exc


@app.get("/health")
def health():
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        return {"status": "ok", "database": "connected"}
    except Exception as exc:
        raise HTTPException(503, "Database unavailable") from exc


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    from html import escape
    from .e3_read_optimization import cached_dashboard_snapshot
    data, m = cached_dashboard_snapshot()
    rows = "".join(
        f"<tr><td>{escape(item['district'])}</td><td>{item['vaccinations']}</td>"
        f"<td>{escape(str(item['updated_at']))}</td></tr>" for item in data
    )
    return ("<!doctype html><html><head><meta charset='utf-8'>"
            "<meta http-equiv='refresh' content='10'>"
            "<title>NIDH Synthetic Dashboard</title>"
            "<style>body{font:16px Arial;max-width:980px;margin:40px auto;color:#18242b;}"
            "table{border-collapse:collapse;width:100%}th,td{border-bottom:1px solid #ddd;padding:12px;text-align:left}"
            "th{background:#eef3f8}.muted{color:#567}a{color:#2364a8}</style></head><body>"
            "<h1>National Immunization Data Hub</h1><p class='muted'>Synthetic demonstration only · refreshes every 10 seconds</p>"
            f"<h2>Total stored vaccination records: {m['stored_vaccinations']}</h2>"
            "<h2>District coverage counts</h2><table><tr><th>District</th><th>Records</th><th>Updated</th></tr>"
            f"{rows}</table><p><a href='/docs'>API documentation</a> · "
            "<a href='/metrics'>Operational metrics</a></p></body></html>")

from .sensor_api import router as sensor_router
app.include_router(sensor_router)
from .m3_control import install_m3_control
install_m3_control(app)


from .conflicts_api import router as conflicts_router
app.include_router(conflicts_router)


# E3 synthetic facility aggregate route; original dashboard and read controls retained.
from .facility_reads import router as _e3_facility_router
app.include_router(_e3_facility_router)
