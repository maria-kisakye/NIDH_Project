# NIDH D1 — Annex C immediate post-acknowledgement hard-kill

## Scope
Exam Annex C requires **at least 20 trials**: send batch, immediately kill the node **that handled the HTTP acknowledgement**, restart and verify record IDs in database. This runner talks **directly to localhost:8000**, which must map to `nidh-api-1`, so the exact HTTP ingress node is known. It sends one batch of 20 **wholly synthetic** vaccinations per trial. NIDH API issues HTTP 202 only after a RabbitMQ quorum publisher confirm; the database is populated asynchronously.

The killed container is an **HTTP API** replica. This demonstrates ingress-node loss after acknowledgement, but is **not a claim** of RabbitMQ quorum-leader or Yugabyte storage-leader kill. Do not label it as a broker-node test. The kill is issued immediately after logging the ACK, with timing recorded. Workers might complete a batch before kill. It uses a single laptop, single physical fault domain.

## Safety
- Uses only `docker kill --signal SIGKILL nidh-api-1` and `docker start nidh-api-1` on a single named node. `api2`, RabbitMQ and database remain running.
- Explicit `--confirm-disruption` opt-in required, stop on any failed trial, try to restore API in `finally`. No `compose down`, volume delete or `rm`.
- Preflight requires all 3 RabbitMQ, 3 YugabyteDB, workers, gateway, two API containers, empty queues, direct API HTTP 200 and YSQL query.
- **Do not run alongside other tests**. Keep machine awake and plugged in. If a trial fails, inspect `d1_summary.json` and restore API manually if needed. Leave original evidence intact.

## Installation and commands

PowerShell in `NIDH_Project`:
```powershell
py -m py_compile .\scripts\run_m4_d1.py
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly
py .\scripts\run_m4_d1.py --mode quick --confirm-disruption
```
Inspect quick output and `docker ps --filter "name=nidh-api-1"`. Only if it passes:
```powershell
py .\scripts\run_m4_d1.py --mode full --confirm-disruption
```

If API does not restart automatically:
```powershell
docker start nidh-api-1
```

## Evidence and interpretation

Under `evidence/m4/d1/SYN-M4-D1-<UTC>-<suffix>/`:
- `configuration.json`: type and scope of test, fixed faults, limitations.
- `vax_sent.jsonl`: append-only record IDs attempted, timestamps and trial ID.
- `vax_ack.jsonl`: append-only IDs for HTTP 202 batches.
- `trial_events.jsonl`: ack timestamp, kill command, time between ACK and SIGKILL invocation, restoration readiness.
- `trial_results.jsonl`: per-trial checks.
- `d1_summary.json`: overall reported PASS/FAIL, lost acknowledged, phantom and logical duplicate counts, reason if stopped.

PASS requires all 20 completed trials, each API killed/restarted, all acknowledged IDs stored, and zero duplicate logical keys. The runner may exit code 2 and still save useful evidence. Never overwrite a failed run.

**Important caveat**: The design contract also depends on RabbitMQ quorum replication and YugabyteDB durability; separate E4 DB-node and worker fault tests add supporting evidence but are not identical to killing an AMQP leader just after publish confirmation. Record that as a limitation honestly.
