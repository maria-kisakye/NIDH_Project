# NIDH Milestone 4 - E1 Baseline Runner (v1)

This package **adds a test script only**. It does not replace the existing NIDH application, modify your Docker Compose files, reset queues, or delete existing data.

This runner implements Annex A E1 with scale divisor **k=20**:

- vaccinations: 611/20 = **30.55 records/second** for 600 seconds, **18,330** records per run;
- sensors: 53/20 = **2.65 readings/second** for 600 seconds, **1,590** readings per run;
- **three 10-minute runs**, separate evidence for each and a cross-run spread summary;
- 160 simulated facilities, 160 simulated sensors and **20% hot-district** distribution;
- vaccination JSON records exactly 1,024 bytes, UUIDv4 record IDs, `SYN-` synthetic labels, seven required vaccine codes, dose 1–3;
- sensor readings sent on the separate `/sensors/batches` ingestion endpoint;
- per-attempt HTTP acknowledgement latency p50/p95/p99 and HTTP errors, observed acknowledged record rate, queue-depth proxy, sampled Docker CPU/memory;
- append-only run-scoped sent and acknowledged logs, post-run YSQL comparison of acknowledged versus stored IDs, missing/phantom/duplicate check;
- one `result.json` per run; `e1_three_run_summary.json` for full E1.

## 1. Install safely

Download `NIDH_M4_E1_Baseline_v1.zip` into Downloads. From your existing `NIDH_Project` PowerShell terminal:

```powershell
$zip = Join-Path $HOME 'Downloads\NIDH_M4_E1_Baseline_v1.zip'
$unpack = Join-Path $env:TEMP 'NIDH_M4_E1_Baseline_v1'
Expand-Archive -LiteralPath $zip -DestinationPath $unpack -Force
powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $unpack 'NIDH_M4_E1_Baseline_v1\Install-M4E1.ps1') -ProjectRoot (Get-Location).Path
```

The installer refuses to overwrite an already-present script with different contents, and makes **no** changes to your application, `.env`, databases or containers.

## 2. Before load testing

- Make sure Docker Desktop and all NIDH services are running and the HTTP gateway works at `http://127.0.0.1:8080/health`.
- Use your verified `scripts/Start-NIDH.ps1 -VerifyOnly` command; ensure vaccination and sensor dashboards return HTTP 200.
- Keep laptop on mains power and prevent sleep. Avoid running multiple load generators in parallel; the state file reserves child IDs for **one controller process**.
- Close unnecessary heavy apps, but do not reconfigure CPU or reboot the laptop just for performance.
- **Never** use `docker compose down -v` or `docker volume prune` during examination experiments.

## 3. Preliminary short smoke test (NOT an E1 run)

```powershell
py .\scripts\run_m4_e1.py --mode quick
```

This uses 20 seconds at **6 vaccinations/s** and **1 sensor/s**. It verifies the full test harness and saves a small run-scoped reconciliation report. Successful quick results **cannot** be counted as a required 10-minute E1 test.

## 4. Perform prescribed E1 (three full runs)

```powershell
py .\scripts\run_m4_e1.py --mode e1-all
```

Run the script without stopping it. It performs three **600-second** runs sequentially with a 15-second separation, followed by bounded queue drains and a read-only database reconciliation. Each run should target 18,330 vaccinations and 1,590 sensor readings.

Alternative: start with only one exam-length run:

```powershell
py .\scripts\run_m4_e1.py --mode e1-one
```

This creates an authentic single 10-minute baseline, **but it is not all three required repetitions**.

## 5. Evidence

Run files are created automatically in:

```text
evidence/m4/e1/SYN-M4-E1-<timestamp>-<id>/
    configuration.json
    vax_sent.jsonl
    vax_ack.jsonl
    vax_requests.jsonl
    sensor_sent.jsonl
    sensor_ack.jsonl
    sensor_requests.jsonl
    monitoring.jsonl
    docker_resources.jsonl
    result.json

evidence/m4/e1/e1_three_run_summary.json
```

`result.json` reports actual **client batch acknowledgement latency**, not record-to-database transaction latency. It separately reports independently queried database completion and recorded-vs-stored reconciliation. Read queue depth as a **lag proxy**, not event age. Docker resource samples are not a capacity extrapolation by themselves.

**IMPORTANT:** Use `integrity_pass` and the actual measured numbers. If a run fails, include the failure, investigate, and rerun with a new run ID if justified. Do not replace failed measurements with targets or mislabel `quick` as E1.

## 6. Examination conditions and limitations

- The selected 160 sensors simulate one reading per sensor per minute; sensor timestamps are synthetic.
- Scale divisor k=20 differs from default k=10; justify with actual hardware (4 physical cores, 8 logical processors, shared 15.47 GiB Docker/WSL limit at last measurement).
- The 20% hot district is synthetic, as specified in Annex A. The remaining events are spread across other district codes.
- The original code's `SYN-` prefix for facility/district identifiers is preserved; describe how this corresponds to Annex B's F0001/D001 field formats.
- This runner does not implement E2, E3, E4, E5, D1, a complete scaling model or an optimisation. Those remain separate tasks.
- Even after an E1 pass, verify the complete Annex C reconciliation under **faults** in E4/D1. E1 alone does not establish zero loss during failures.
- Dataset and run logs are local generated evidence; `evidence/` should remain ignored by Git until selected report/log files are intentionally submitted.
- Document significant AI assistance in the milestone AI-use declaration. Independently verify the recorded results and explain the code during examination; no AI during the supervised session.
