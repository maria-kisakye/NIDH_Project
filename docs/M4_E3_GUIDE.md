# NIDH Milestone 4 — E3 dashboard concurrency under ingestion

## What the test measures

The official test holds **200 virtual user sessions for 600 seconds** and simultaneously ingests **18,330 vaccinations plus 1,590 sensor readings** at the E1 scale-20 baseline rate. The clients are split: **140 hot national dashboard users** (~70%), **60 facility-level synthetic aggregate users** (~30%). Each user makes periodic GET requests with approximately a 10-second average think interval. They are 200 **active virtual sessions**, not 200 HTTP requests permanently in flight; we measure the actual maximum in-flight HTTP calls separately. Different API query costs mean the exact **measured request** split may deviate slightly from 70:30; this is reported rather than hidden.

### Real endpoint integration

The original NIDH service exposed `/dashboard`, `/coverage`, `/metrics` but **not an authenticated per-facility endpoint**. This package therefore adds a minimal GET `/facilities/{facility_id}/summary`. It performs a parameterised SQL `COUNT(*)` and `MAX(recorded_at)` over synthetic vaccination records by facility, returns only aggregate data, authenticates the existing **national_analyst** role and writes to the existing read audit. It makes no schema changes, and never returns child IDs, vaccination payloads or API keys. It does, however, add audit rows, which is intended behaviour.

This prototype has **no proven application/Redis dashboard cache**. “Hot” means that many clients repeatedly request the same national dashboard. **Do not claim 70% cache hits**. The per-facility query currently uses the existing schema/index design, which may be costly under load; measure that honestly. If a cached read model or facility index is later added as the required optimisation, repeat a comparable test.

## Preparation and safe installation

In PowerShell, opened in `C:\Users\HP ENVY\Documents\NIDH_Project`:

```powershell
$zip = Join-Path $HOME 'Downloads\NIDH_M4_E3_Dashboard_v1.zip'
$unpack = Join-Path $env:TEMP 'NIDH_M4_E3_Dashboard_v1'
Expand-Archive -LiteralPath $zip -DestinationPath $unpack -Force
powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $unpack 'NIDH_M4_E3_Dashboard_v1\Install-M4E3.ps1') -ProjectRoot (Get-Location).Path
py -m py_compile .\app\nidh\api.py .\app\nidh\facility_reads.py .\scripts\run_m4_e3.py
```

The installer backs up `app/nidh/api.py` under `artifacts/e3_backup/` and changes only `api.py` to register the new route, adds `app/nidh/facility_reads.py`, plus a standalone script and this guide. It does NOT touch the RabbitMQ/YugabyteDB volumes, original E1/E2 results or `.env`. Never print the national key.

Rebuild **only** both API replicas to make the new route available:

```powershell
$f = @(
 '-f','compose.yaml','-f','compose.yugabyte.yaml','-f','compose.app.yaml',
 '-f','compose.sensors.yaml','-f','compose.m3control.yaml',
 '-f','compose.reminders.yaml','-f','compose.gateway.yaml','-f','compose.conflicts.yaml'
)
docker compose @f config -q
docker compose @f up -d --build api api2
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly
```

Smoke-run the new E3 harness:

```powershell
py .\scripts\run_m4_e3.py --mode quick
```

This quick run lasts 20 seconds, with 20 active users, and baseline concurrent vaccination+sensor ingestion. It is NOT an official E3 run.

If the quick harness succeeds and the queue has drained, run the actual E3 experiment:

```powershell
py .\scripts\run_m4_e3.py --mode e3
```

The runner records the dashboard GET requests at `evidence/m4/e3/SYN-M4-E3-.../read_requests.jsonl`, and writes monitoring and Docker resource samples, `configuration.json` and a top-level `result.json`. A self-contained E1-style background ingestion subfolder contains all original synthetic sent/ack logs, queue depth and YSQL database reconciliation. Its inner report is labelled E1 because the E1 engine is reused, but the outer report identifies E3; these E3 recordings are NOT included in the original E1 three repetitions.

The runner uses the original E1 child-ID reservation state file `evidence/m4/e1/_child_counter.json`. **Do not delete that file or run concurrent generators outside this harness.** The E3 runner itself owns its parallel ingestion and dashboard threads.

Important labels for the report:
- `read_requests_per_second_measured`: observed dashboard GET requests divided by 600 seconds.
- `virtual_users`: 200 active clients, not a claim about simultaneous in-flight requests.
- `max_simultaneously_in_flight_http_requests_measured`: highest actually observed outstanding GETs.
- `hot_dashboard.latency_ms`, `facility_summary.latency_ms`: client-side p50/p95/p99 for actual GETs.
- `hot_dashboard.http_errors_or_invalid` and `facility_summary.http_errors_or_invalid`: failed or malformed responses.
- `observed_hot_request_share_percent`: measured fraction of hot GETs.
- `ingestion_integrity_pass`: result of the simultaneous vaccinated/sensor ingestion YSQL reconciliation.
- `monitoring_and_resources`: sampled queue depths and Docker resources.

If ingestion reconciliation is false at its bounded drain deadline, do NOT declare permanent loss; check queue and run a post-drain check before drawing that conclusion. Keep all original results. A test under saturation may be recorded as a valid failure; do not hide HTTP errors or edit measurement data.

## Preserve results

```powershell
$backupDir = Join-Path $HOME 'Documents\NIDH_Backups'
New-Item -ItemType Directory -Path $backupDir -Force | Out-Null
$backup = Join-Path $backupDir ('NIDH_E3_Results_' + (Get-Date -Format 'yyyyMMdd_HHmmss') + '.zip')
Compress-Archive -Path '.\evidence\m4\e3' -DestinationPath $backup -CompressionLevel Optimal
Get-Item $backup | Select-Object Name, Length, FullName
Get-FileHash $backup -Algorithm SHA256
```

No destructive resets: **do not** run `docker compose down -v`, `docker volume prune` or delete existing evidence. Synthetic only; no real patient data, no real SMS. Keep genuine timestamped measurements and disclose AI-assisted code in the required exam declarations.
