"""NIDH sensor ingestion. Separate quorum queue; mock alerts only, no real SMS."""
import hashlib
import json
import logging
import re

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field

from .common import db_connect

router = APIRouter(prefix="/sensors", tags=["Sensors (synthetic only)"])
log = logging.getLogger("nidh.sensor_api")


class Reading(BaseModel):
    reading_id: str
    sensor_id: str
    facility_id: str
    ts: str
    temp_c: float


class SensorBatch(BaseModel):
    readings: list[Reading] = Field(min_length=1, max_length=500)


@router.post("/batches", status_code=202)
def post_sensor_batch(batch: SensorBatch, idempotency_key: str = Header(..., alias="Idempotency-Key")):
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", idempotency_key):
        raise HTTPException(400, "Unsafe sensor idempotency key")
    readings = [r.model_dump(mode="json") for r in batch.readings]
    reading_ids = [r["reading_id"] for r in readings]
    if any(not r.startswith("SYN-") for r in reading_ids):
        raise HTTPException(400, "Only SYN- synthetic reading identifiers are accepted")
    if len(reading_ids) != len(set(reading_ids)):
        raise HTTPException(400, "Repeated reading_id within same batch")
    digest = hashlib.sha256(json.dumps(readings, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO sensor_batch_ledger (batch_key,content_sha,expected_records) "
                    "VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                    (idempotency_key, digest, len(readings)),
                )
                cur.execute("SELECT content_sha,status FROM sensor_batch_ledger WHERE batch_key=%s", (idempotency_key,))
                state = cur.fetchone()
    except Exception as exc:
        log.exception("Sensor ledger unavailable")
        raise HTTPException(503, "Sensor ledger unavailable") from exc
    if state is None:
        raise HTTPException(503, "Sensor ledger was not readable")
    if state[0] != digest:
        raise HTTPException(409, "Idempotency-Key reused for different sensor data")
    if state[1] == "COMPLETED":
        return {"batch_key": idempotency_key, "status": "COMPLETED", "replayed": True,
                "status_url": f"/sensors/batches/{idempotency_key}"}

    # Reuse the exact publisher-confirm function already proven by the vaccination test.
    # Dynamic import avoids a circular import when FastAPI registers this router.
    from .api import _publish
    try:
        _publish({"batch_key": idempotency_key, "readings": readings}, "sensor.telemetry")
    except Exception as exc:
        log.exception("Sensor queue confirm failed")
        raise HTTPException(503, "No durable sensor queue confirmation; retry same key") from exc
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE sensor_batch_ledger SET queued_at=COALESCE(queued_at, now()), "
                    "status=CASE WHEN status='PENDING' THEN 'QUEUED' ELSE status END "
                    "WHERE batch_key=%s", (idempotency_key,),
                )
    except Exception:
        log.warning("Sensor ledger update failed AFTER confirmed publication", exc_info=True)
    return {"batch_key": idempotency_key, "status": "ACCEPTED", "queue": "sensor.telemetry",
            "count": len(readings), "durability": "RabbitMQ quorum queue publisher-confirmed",
            "status_url": f"/sensors/batches/{idempotency_key}"}


@router.get("/batches/{batch_key}")
def sensor_status(batch_key: str):
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT status,expected_records FROM sensor_batch_ledger WHERE batch_key=%s", (batch_key,))
                row = cur.fetchone()
                if row is None:
                    raise HTTPException(404, "Sensor batch not found")
                cur.execute("SELECT outcome,COUNT(*) FROM sensor_batch_outcomes WHERE batch_key=%s GROUP BY outcome", (batch_key,))
                counts = dict(cur.fetchall())
        return {"batch_key": batch_key, "status": row[0], "expected_records": row[1],
                "accounted_records": sum(counts.values()), "outcomes": counts}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(503, "Sensor status unavailable") from exc


@router.get("/stats")
def sensor_stats():
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM sensor_readings")
                readings = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM sensor_alerts")
                alerts = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM sensor_rejections")
                rejected = cur.fetchone()[0]
        return {"sensor_readings": readings, "temperature_alerts": alerts,
                "rejected_readings": rejected, "threshold_c": {"min": 2, "max": 8},
                "threshold_is_assumed_for_demo": True, "alerts_delivery": "MOCK-LOG-ONLY"}
    except Exception as exc:
        raise HTTPException(503, "Sensor metrics unavailable") from exc


@router.get("/alerts")
def sensor_alerts(limit: int = 20):
    limit = max(1, min(limit, 100))
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT reading_id,sensor_id,facility_id,temp_c,reason,created_at "
                    "FROM sensor_alerts ORDER BY created_at DESC LIMIT %s", (limit,),
                )
                rows = cur.fetchall()
        return {"mock_alerts": [dict(reading_id=r[0], sensor_id=r[1], facility_id=r[2],
                                     temp_c=r[3], reason=r[4], created_at=r[5]) for r in rows]}
    except Exception as exc:
        raise HTTPException(503, "Sensor alert log unavailable") from exc


@router.get("/dashboard")
def sensor_dashboard():
    from fastapi.responses import HTMLResponse
    from html import escape
    stats = sensor_stats()
    alerts = sensor_alerts(limit=10)["mock_alerts"]
    rows = "".join(
        "<tr><td>" + escape(a["sensor_id"]) + "</td><td>" + escape(a["facility_id"]) +
        "</td><td>" + str(a["temp_c"]) + "</td><td>" + escape(a["reason"]) + "</td></tr>"
        for a in alerts
    )
    return HTMLResponse("<html><head><meta http-equiv='refresh' content='10'>"
        "<title>NIDH Sensor Monitoring</title><style>body{font:16px Arial;max-width:940px;margin:30px auto}"
        "table{border-collapse:collapse;width:100%}td,th{padding:10px;border:1px solid #ddd}</style></head><body>"
        "<h1>NIDH Synthetic Fridge Sensors</h1><p>MOCK ALERTS ONLY, no messages sent.</p>"
        f"<h2>Stored readings: {stats['sensor_readings']}</h2>"
        f"<h2>Temperature alerts: {stats['temperature_alerts']}</h2>"
        "<p>Demonstration threshold ASSUMED 2–8 °C; actual policy may vary by vaccine.</p>"
        "<table><tr><th>Sensor</th><th>Facility</th><th>Temperature °C</th><th>Reason</th></tr>" +
        rows + "</table><p><a href='/dashboard'>Vaccination dashboard</a></p></body></html>")
