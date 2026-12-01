# NIDH — sensor pipeline extension (additive, synthetic only)

This extends the *existing* verified NIDH stack. It does not replace `compose.yaml`, `compose.app.yaml`, `compose.yugabyte.yaml`, RabbitMQ, database volumes, or vaccination processing.

## 0. Copy correctly

Extract the ZIP; **copy its contents** (`app/`, `db/`, `scripts/`, `compose.sensors.yaml`) into the existing `NIDH_Project` root. In VS Code, the correct files are `app/nidh/sensor_api.py` and `app/nidh/sensor_worker.py`. **Do not put them under `app/nidh/app/nidh/`.**

Only edit the *existing* correct `app/nidh/api.py` (the one beside `worker.py`), add at the very bottom, and save:

```python
from .sensor_api import router as sensor_router
app.include_router(sensor_router)
```

No existing lines need removal. Make sure your `app/nidh/api.py` contains the *corrected* publisher: `ch.basic_publish(...)` WITHOUT checking `confirmed is True`, AND keeps `ch.confirm_delivery()`.

## 1. Create sensor tables (additive)

From VS Code PowerShell, in `NIDH_Project`:

```powershell
Get-Content .\db\sensor_schema.sql -Raw | docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -v ON_ERROR_STOP=1
```

Expected five `CREATE TABLE` lines (or notices if already there). Never use `down -v`.

## 2. Start the sensor worker and rebuild the API

```powershell
docker compose -f compose.yaml -f compose.yugabyte.yaml -f compose.app.yaml -f compose.sensors.yaml config -q
docker compose -f compose.yaml -f compose.yugabyte.yaml -f compose.app.yaml -f compose.sensors.yaml up -d --build api sensor_worker
```

This runs the same already-tested FastAPI with an additional `/sensors/*` router, and a dedicated lower-priority logical sensor processing worker. Existing vaccination workers continue running.

## 3. Test the sensor path

```powershell
Invoke-RestMethod http://127.0.0.1:8000/sensors/stats
py .\scripts\sensor_demo_client.py --count 20 --seed 101
```

First fresh batch expected: HTTP 202 `ACCEPTED`; eventually `COMPLETED`, with 20 stored readings and **2 mock temperature alerts** (first reading 11.4 °C, second -1.2 °C, simulated assumed threshold 2–8 °C). No real SMS is sent.

Open http://127.0.0.1:8000/sensors/dashboard or `/docs`.

## 4. Test retry idempotency

```powershell
py .\scripts\sensor_demo_client.py --count 20 --seed 101 --replay
```

Expected: completed/replayed state, **no increase** in stored readings and alerts. The generator uses deterministic UUIDv5 suffixes only for repeatable **sensor** demo identifiers. Vaccination Annex B requires UUIDv4 for `record_id` — correct the separate vaccination load generator before E1-E6.

## 5. Verify actual database counts

```powershell
docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -c "SELECT COUNT(*) AS readings FROM sensor_readings; SELECT COUNT(*) AS alerts FROM sensor_alerts;"
```

The count should be 20 readings and 2 mock alerts for one fresh 20-reading batch, unless you've already submitted other synthetic sensor data.

## 6. Troubleshooting safely

```powershell
docker compose -f compose.yaml -f compose.yugabyte.yaml -f compose.app.yaml -f compose.sensors.yaml ps
docker compose -f compose.yaml -f compose.yugabyte.yaml -f compose.app.yaml -f compose.sensors.yaml logs --tail 80 api sensor_worker
```

Do **not** delete volumes, run `docker compose down -v`, or change RabbitMQ queue configuration. The sensor queue `sensor.telemetry` already exists from the starter. Verify its quorum members separately with the management UI if needed.

## Known limits; do NOT claim complete NIDH validation yet

- 2–8 °C is an **assumed demo threshold**, not prescribed by the examination; actual vaccine-specific ranges vary.
- This test verifies isolated sensor processing, persistent readings, durable queued batches, and mock temperature-alert *log entries* only.
- No real SMS/USSD, authenticated access or TLS; exam Annex B still requires role-gated reads and audit logs.
- No continuous 1-reading/minute generator; use a load generator for Annex A E1-E6.
- No throughput/lag/p95 tests, delivery failover or D1 reconciliation yet.
- Sensor batch ledger and sensor queue may need additional concurrency/DLQ handling for hostile workloads; local prototype only.
- The starter's vaccine data generator has separate Annex B schema gaps; do not treat old smoke tests as conforming scaled tests.

**Student must personally inspect, understand, run, test, and document use of these AI-assisted files.**
