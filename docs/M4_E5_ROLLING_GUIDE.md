# NIDH M4 E5 — Rolling service restarts while ingesting

## Goal

Run a 10-minute, k=20 synthetic baseline workload while sequentially restarting one service container at a time. The two FastAPI replicas restart at 120s and 210s, followed by worker0 at 300s, worker1 at 390s and worker2 at 480s. A restart is not attempted until the preceding service has returned to its health/running state. Measurements are saved to `evidence/m4/e5/SYN-M4-E5-*/`.

## Safety and limitations

- Test on your **local synthetic exam system only**, never production.
- The script requires `--confirm-disruption` and executes Docker `restart` (not `kill`) only for the five explicit API/worker containers; it does not touch YugabyteDB or RabbitMQ in E5. It never removes containers, data or volumes.
- It will try `docker start` for any targeted container found stopped, even if interrupted.
- Worker readiness check confirms the process is still running after 3 seconds, **not** that its RabbitMQ consumer has rejoined. Use ingestion reconciliation and queue metrics to evaluate processing recovery.
- The workload uses the E1 runner's append-only sent/ack logs, synthetic child-ID reservation file and Annex C reconciliation. Keep `evidence/m4/e1/_child_counter.json` and all experiment evidence.
- An E5 `pass=True` is **not** the same as zero downtime. The separate `availability_probes.jsonl` and success percentages document any disruptions.
- This is a single-host and single logical-zone demonstration; it doesn't measure an actual multi-zone rolling upgrade.

## Commands (from NIDH_Project)

Compile: `py -m py_compile .\scripts\run_m4_e5.py`

Check infrastructure:

`powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly`

Quick simulated rehearsal, 48 seconds, two API restarts:

`py .\scripts\run_m4_e5.py --mode quick --confirm-disruption`

Full exam E5, 10 minutes, two API and three worker restarts:

`py .\scripts\run_m4_e5.py --mode full --confirm-disruption`

If a restart fails or health doesn't recover: **do not launch a second test** until `docker ps` and `/health`, `/dashboard`, `/sensors/dashboard` succeed. Check `evidence/m4/e5/SYN-M4-E5-*/e5_summary.json` and `rolling_events.jsonl`. For stopped containers only, manual recovery: `docker start nidh-api-1 nidh-api2-1 nidh-worker0-1 nidh-worker1-1 nidh-worker2-1`.

## Evidence

- `configuration.json`: exact schedule and synthetic load config
- `rolling_events.jsonl`: restarts and readiness checks, with UTC timestamps
- `availability_probes.jsonl`: gateway /health, national vaccination dashboard, and sensor dashboard status and latency
- `background_ingestion/SYN-M4-E1-*/`: append-only sent/ack, monitoring, Docker CPU/RAM, PostgreSQL-compatible YSQL ledger and outcome reconciliation
- `e5_summary.json`: counts, status, HTTP latency, post-drain integrity, and observed availability percentage

Preserve originals and back up `evidence/m4/e5` once run. Avoid editing `e5_summary.json` or changing initial fault timestamps. It is valid evidence if throughput, availability, or integrity fails; report what happened.
