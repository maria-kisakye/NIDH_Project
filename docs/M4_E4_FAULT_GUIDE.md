# Milestone 4 E4 — Fault injection and five-minute recovery evidence

## Scope

This standalone runner reuses `scripts/run_m4_e1.py` for synthetic vaccination + sensor ingestion, YSQL reconciliation, queued message observations and Docker CPU/memory samples. It changes no application or database code. It **intentionally issues `docker kill` and `docker start`** against one explicitly named container per invocation. It requires `--confirm-disruption` and refuses to start if its expected NIDH containers are already stopped or there is a RabbitMQ backlog (when the observability response provides queue depth).

**Run on the student's local disposable synthetic environment only**, not on public infrastructure or production systems. You should have E1/E2/E3 evidence backed up. The controller attempts restoration even on failures, but you must independently check it after each run.

## Prescribed methodology

For each full test: **5 minutes before fault**, **60 seconds with a failed container**, then **5 minutes after restarting it**, while both baseline vaccination (30.55/s at k=20) and sensor (2.65/s) producers run. Each full test therefore executes for 11 minutes plus post-drain reconciliation time. Exact wall times and response samples are logged. Three independent scenarios:

1. `api2`: Kill `nidh-api2-1` to examine gateway/API failover. Expect possible transient 5xx or timeouts. The single Nginx gateway remains a SPOF and this is not zero-downtime proof.
2. `worker0`: Kill `nidh-worker0-1` to examine buffering/recovery of that queue partition. Track ready/unacknowledged depth and late completion.
3. `yb2`: Kill one YugabyteDB node `nidh-yb2-1` to examine two-surviving-replica operation and recovery. **All three DB nodes run on one physical laptop in one logical zone**, so this is not site failure tolerance. Never kill a second DB node while the first is down.

This is different from D1, which requires *immediate post-acknowledgement* database node kills in 20 separate trials; E4 should not be mislabeled D1.

## Usage from project PowerShell

```powershell
py -m py_compile .\scripts\run_m4_e4.py
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly
py .\scripts\run_m4_e4.py --mode quick --fault api2 --confirm-disruption
```

Then check Docker recovered and inspect the JSON before proceeding:

```powershell
py .\scripts\run_m4_e4.py --mode full --fault api2 --confirm-disruption
py .\scripts\run_m4_e4.py --mode full --fault worker0 --confirm-disruption
py .\scripts\run_m4_e4.py --mode full --fault yb2 --confirm-disruption
```

Do **one experiment at a time**, and run `Start-NIDH.ps1 -VerifyOnly` between tests. Review the E4 report each time. If `integrity=False`, keep results and investigate; do not immediately rerun. Explicitly check RabbitMQ queues are drained before the next experiment.

## Evidence

Each run writes immutable distinct folder under `evidence/m4/e4/SYN-M4-E4-<FAULT>-.../`:

- `configuration.json` actual planned phases and target rates
- `fault_events.jsonl` timestamps and outcome of kill/restart
- `availability_probes.jsonl` HTTP health/dashboard/observability response codes, timeouts and latencies, classified by phase
- `background_ingestion/SYN-M4-E1-.../` complete synthetic sent, ack and YSQL stored ID logs, queue sample, Docker CPU/memory stats, result reconciliation
- `fault_summary.json` summary: request availability by phase, observed ingestion counts/integrity, final faulted container running state

**All numerical claims should be taken from `fault_summary.json` / background `result.json`**. A health 200 during a DB node failure does not alone prove database write availability. Use actual accepted/stored IDs and temporal observations for conclusions.

## Recovery procedure if something goes wrong

Do not delete volumes. In PowerShell:

```powershell
docker start nidh-api2-1
docker start nidh-worker0-1
docker start nidh-yb2-1
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly
```

These commands do not delete data but only start named containers if stopped. Do **not** run `docker compose down -v`.

## Methodological notes

- The `--mode quick` test (12s baseline + 8s outage + 20s recovery, 40 seconds) is a harness smoke test, not an official E4 trial.
- `--mode full` uses precisely the required 5min pre and 5min post restart windows, plus the 60s fault dwell.
- The E1 producer is sequential for each stream. Under overload it may miss scheduled generation without losing acknowledged data. Report those distinctions honestly (E3 already showed this).
- Probe frequency is ~5 seconds, so short outages between samples can be missed. Docker event timestamps document fault duration.
- Initial ledger reconciliation may fail when the recovery/drain budget is insufficient; preserve it and verify again, as in E2.
