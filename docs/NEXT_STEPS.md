# NIDH installation and next checkpoints

## After running the organiser

1. Check: `./scripts/nidh.ps1 validate` and `./scripts/nidh.ps1 status` in PowerShell. No new containers are started by the organiser.
2. Check that `app/nidh/api.py`, `common.py`, and `worker.py` remain in the same directory as `sensor_api.py` and `sensor_worker.py`.
3. If an accidental duplicate `app/nidh/app/nidh` folder exists, do NOT delete it automatically; review and archive it separately after successful verification.
4. The existing `.env` remains untouched. **Never commit it.**

## Next implementation checkpoint: sensors (not activated during organisation)

1. Open the active `app/nidh/api.py` (not the accidentally nested one). Add the following at the **end of the file**, exactly once:

```python
from .sensor_api import router as sensor_router
app.include_router(sensor_router)
```

2. Create sensor tables (safe, `CREATE TABLE IF NOT EXISTS`):

```powershell
Get-Content .\db\sensor_schema.sql -Raw | docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -v ON_ERROR_STOP=1
```

3. Validate and build/start sensor API and worker:

```powershell
.\scripts\nidh.ps1 validate
.\scripts\nidh.ps1 start-sensors
```

4. Test real results:

```powershell
py .\scripts\sensor_demo_client.py --count 20 --seed 101
Invoke-RestMethod http://127.0.0.1:8000/sensors/stats
```

Expected test outcome with fresh sensor tables: HTTP 202 on first submission, 20 sensor readings, two mock alerts; verify rather than assume.

## Afterwards, strict order based on examination marks

- Annex B generator + sent/ACK logs; record_id UUIDv4, SYN-prefixed child/metadata; facility/district IDs; padding.
- Mandatory role-restricted reads, read audit and privacy/TLS treatment.
- Measured workload generator and metrics (p50, p95, p99; queue lag, throughput, errors; CPU/RAM).
- Replication/fault tests and Annex C reconciliation; E1–E6, D1; then scaling + optimisation.
- Nginx and duplicate API for availability if time/assessment calls for it, not ahead of compulsory gaps.
- README, single cold-start setup, `CONTRIBUTIONS.md`, `THIRD_PARTY.md`, short demo video, final report/slides.

**Caution:** `scripts/nidh.ps1 start` starts an already-initialised core stack with a single command. A verified first-run cold-start bootstrap is **not yet implemented**; a correct README must disclose this until we add one.

Never use `docker compose down -v`, `docker system prune --volumes`, or delete Docker volumes while preserving the current work.
