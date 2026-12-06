# NIDH Milestone 4 — E2 Campaign Burst & 2×/3× Stress

This document describes how to run the **exam-prescribed E2** using the currently working NIDH system. This package installs a **test script only**. Do not change Docker, CPU allocations, database volumes, or encryption settings to use it.

## Annex A requirements

At **k=20** (4 physical CPU cores, 8 logical processors, 32GB system RAM, last reported Docker memory ceiling 15.47 GiB):

| Experiment stage | Duration | Vaccine workload | Sensor workload |
|---|---:|---:|---:|
| Campaign burst | **1,800s (30min)** | **55,000 total records**, 5-min linear ramp / 15-min plateau at **40.75 records/s** / 10-min linear decay | **2.65/s**, 4,770 total |
| Stress 2× | **300s (5min)** | **81.5 records/s**, 24,450 total | **2.65/s**, 795 total |
| Stress 3× | **300s (5min)** | **122.25 records/s**, 36,675 total | **2.65/s**, 795 total |

Total across all three full E2 stages: **116,125 vaccination records and 6,360 sensor readings**, if the generator sends and all stages acknowledge their targets. These are **CALCULATED** targets, never label them as achieved until the program has measured them. The exam's 815/s national plateau is rounded: the exact area of a 5/15/10-minute trapezoid at 40.75/s is 55,012.5 records, whereas the separate prescribed total is 55,000. The runner preserves the exact 55,000 total and the 5/15/10-minute shape by normalising the integrated traffic profile.

The workload contains a 20%-hot district, 160 facilities and sensors, Annex-B-style 1,024-byte vaccine records and wholly synthetic identifiers. It **reuses the E1 persisted child counter**, stored at `evidence/m4/e1/_child_counter.json`, to avoid child-ID collisions across experiments. Do NOT delete or edit that counter or run two generators concurrently.

The vaccine workload uses a bounded concurrent submission pool (8 workers by default) to avoid artificially capping the offered rate at one outstanding HTTP request. Client HTTP acknowledgment latency is separate from database commit time. Some queued batches may complete in the drain interval after the observation window; record this distinction. Under saturation, failure, queue lag, errors or shedding are scientifically valuable results: do not delete them or call them successful.

## Preparation

1. Preserve the E1 original `evidence/m4/e1/` and its ZIP backup (already done).
2. Verify `scripts/run_m4_e1.py` exists: E2 imports its tested data generator, SQL queries and metrics helpers.
3. Run `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly` to confirm core service health.
4. Put the laptop on power and prevent sleep. Do not run other load generators concurrently.
5. Confirm sufficient free disk space and verify the already-functional `http://127.0.0.1:8080/health`, `/sensors/stats` and `/system/observability` endpoints. Avoid restarting containers during normal E2.

## Install in project root (PowerShell)

```powershell
$zip = Join-Path $HOME 'Downloads\NIDH_M4_E2_Campaign_v1.zip'
$unpack = Join-Path $env:TEMP 'NIDH_M4_E2_Campaign_v1'
Expand-Archive -LiteralPath $zip -DestinationPath $unpack -Force
powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $unpack 'NIDH_M4_E2_Campaign_v1\Install-M4E2.ps1') -ProjectRoot (Get-Location).Path
```

## First: smoke test the E2 harness

```powershell
py .\scripts\run_m4_e2.py --mode quick
```

This is a 20s reduced-load test (120 vaccinations and 20 sensor readings). It is **NOT** E2 evidence. It checks whether the gateway, load generator, logging, database reconciliation and monitoring can work together.

## Execute official E2

```powershell
py .\scripts\run_m4_e2.py --mode e2-all
```

This runs burst, stress 2× and stress 3× **in order**, with distinct run IDs and output directories. It saves `evidence/m4/e2/e2_three_stage_summary.json` and each stage's `result.json`. If a step-stress stage saturates, the runner may exit with code **2** and still save valid evidence. Do not overwrite failed runs or treat their target as the measured rate.

If interruptions require running one stage independently, use:

```powershell
py .\scripts\run_m4_e2.py --mode burst
py .\scripts\run_m4_e2.py --mode stress2
py .\scripts\run_m4_e2.py --mode stress3
```

Do not claim `e2-all` was completed if only one stage actually ran. Preserve individual results and document which run IDs were executed.

## Evidence structure

```text
evidence/m4/e2/
    SYN-M4-E2-BURST-.../
       configuration.json
       vax_sent.jsonl
       vax_ack.jsonl
       vax_requests.jsonl
       vax_batch_times.jsonl
       sensor_sent.jsonl
       sensor_ack.jsonl
       sensor_requests.jsonl
       sensor_batch_times.jsonl
       monitoring.jsonl
       docker_resources.jsonl
       result.json
    SYN-M4-E2-STRESS2-.../...
    SYN-M4-E2-STRESS3-.../...
    e2_three_stage_summary.json
```

Each `result.json` contains actual p50/p95/p99 client HTTP acknowledgement latency, attempted/acknowledged request counts, HTTP errors, per-minute **target versus measured** records, peak ready/unacknowledged RabbitMQ queue-depth samples, Docker CPU and memory samples, database completion counts, and run-scoped Annex C comparisons of sent/acknowledged/stored IDs. Queue depth is a lag **proxy**, not actual message age. All actual results are marked **MEASURED**, while targets are calculated. Step stress saturation must be interpreted using throughput, queue-depth changes, latency, errors, and any shed load.

If queue drain takes longer than the bounded drain window, record the incomplete reconciliation instead of concealing it. A failed integrity check does not automatically mean lost acknowledged data; inspect its specific missing/phantom/duplicate counts and database completion status.

## Preservation after completion

Once results are produced, make an independent ZIP backup outside the project, analogous to your verified E1 backup:

```powershell
$folder = Join-Path $HOME 'Documents\NIDH_Backups'
New-Item -ItemType Directory -Path $folder -Force | Out-Null
$backup = Join-Path $folder ('NIDH_E2_Results_' + (Get-Date -Format 'yyyyMMdd_HHmmss') + '.zip')
Compress-Archive -Path '.\evidence\m4\e2' -DestinationPath $backup -CompressionLevel Optimal
Get-Item $backup | Select-Object FullName, Length
Get-FileHash $backup -Algorithm SHA256
```

Review the ZIP, then keep an independent private USB or cloud copy if possible. Do not commit bulk evidence files to Git without reviewing contents; the folder is currently ignored. Never use `docker compose down -v` or `docker volume prune` during your exams.

## Measurement limits / ethical rules

- No real patient or SMS data. Mocked sensor alerts and caregiver reminders remain mock-only.
- This experiment provides no fault-injection evidence by itself; E4, E5, D1 remain to be run separately.
- The examination requires honest analysis and explicit AI-use declaration. Explain the generator and independently validate your numbers. Do not use AI during supervised examinations.
