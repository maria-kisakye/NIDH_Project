# NIDH E6 batch replay and Annex C audit (additive)

This package adds only `scripts/run_e6_replays.py`; the existing API, worker, schemas, .env, Compose and Docker data volumes are **not changed**.

## Prerequisites

- Your current 14-container NIDH project is operational and `py scripts/annex_b_client.py` already works.
- Gateway at `http://127.0.0.1:8080` is available.
- Existing append-only evidence logs are located at `evidence/m4/annex_c_logs/sent.jsonl` and `ack.jsonl`.
- Run the commands in PowerShell from `NIDH_Project`.

## Install safely

Download the ZIP and extract it to an isolated temp directory. The installer refuses to replace a script with different contents:

```powershell
$zip = Join-Path $HOME 'Downloads\NIDH_E6_Replay_Audit_v1.zip'
$unpack = Join-Path $env:TEMP 'NIDH_E6_Replay_Audit_v1'
Expand-Archive -LiteralPath $zip -DestinationPath $unpack -Force
powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $unpack 'NIDH_E6_Replay_Audit_v1\Install-E6Audit.ps1') -ProjectRoot (Get-Location).Path
```

## Run a small verification first

```powershell
py .\scripts\run_e6_replays.py --mode quick
```

This uses **3 fresh batches of 10 records**, replays one of them, then queries YSQL and checks sent/ack logs against the stored IDs. This is a smoke test, **not** the prescribed 3% experiment.

## Run the entire E6 replay experiment

```powershell
py .\scripts\run_e6_replays.py --mode full
```

This sends **100 separate fresh 10-record batches**, replays **exactly 3% (3 batches) once**, then sends **one 500-record batch plus THREE more identical replays**. The manifests are saved under `evidence/m4/annex_b_manifests` and stable across retries. All records are synthetic UUIDv4, padded to 1024 bytes by the existing generator. The 500-record batch is distinct from the 100 small batches.

The tool independently queries `batch_outcomes`, `batch_ledger` and `vaccinations` through `docker compose ... ysqlsh`, then reads the exact `sent.jsonl` and `ack.jsonl` records corresponding to these E6 batches.

It verifies:

- **Lost**: all acknowledged record IDs are present in the database.
- **Phantom**: no in-scope database IDs exist that were not sent by the generator.
- **Logical duplicates**: no repeated `record_id` nor `(child_id, vaccine_code, dose_no)` among the test records.
- Each batch has `COMPLETED` status, and exactly its original number of rows stored.
- Replayed requests return `202` with the `replayed` flag and do not add records.

It writes `evidence/m4/e6/reconciliation_full.json`. Earlier preliminary batches that predate Annex C logging are **intentionally excluded from this scoped audit**. This is **not** a claim that the entire database has passed Annex C reconciliation: complete experiments require a clean, fully logged test dataset or global accounting.

If interrupted, rerun the same command: the generator reuses existing saved manifests and records, and server idempotency makes retries safe. Existing append-only logs may accumulate duplicate attempts; the audit checks **unique IDs**, not raw log entry counts.

This does **not** implement or prove D1 node-kill durability, E1 baseline, E2 burst, E3 concurrency, E4 fault menu or E5 rolling restart. They are separate required experiments.

## Recheck saved runs without sending

```powershell
py .\scripts\run_e6_replays.py --mode audit-only
```

**Note:** HTTP 202 means broker-acknowledged admission, not immediately persisted in YugabyteDB. The script waits for completed batch status, then independently compares the resulting database rows with IDs in the sent/ack logs.

Keep the generated evidence and record the actual output; do not invent results. No real caregiver data, phone numbers, credentials or SMS are used.
