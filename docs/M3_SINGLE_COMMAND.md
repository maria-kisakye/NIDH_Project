# NIDH Milestone 3 — Single-command deployment

Use **synthetic data only**. This project uses a **single laptop** with 14 Docker services, one logical network and database RF3 within **one placement zone**. It is not multi-zone production deployment.

## Before starting

- Windows 11 with Docker Desktop + WSL 2, PowerShell 5.1+, Docker Compose plugin.
- All seven `compose*.yaml` files and the five `db/*.sql` scripts installed, as well as `scripts/setup-queues.ps1`.
- Private `.env` is **never committed**. If absent, the startup script generates private local mock credentials from `.env.example`.
- Only `SYN-` synthetic identifiers/data; no real SMS.
- Docker Desktop running and sufficient disk space.

## One start command from NIDH_Project root

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1
```

If source code has changed since building images:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -Rebuild
```

Read-only verification (does not start or change anything):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly
```

### Script behaviour

1. Verify Docker/Compose and local synthetic secrets; create missing local keys without printing them.
2. Preserve **all existing database and queue volumes**; only prepare ownership of **new empty** YugabyteDB volumes.
3. Start the 3 RabbitMQ nodes and 3 YugabyteDB nodes in a safe order.
4. Apply the existing schemas and additive migrations (`CREATE IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`).
5. Declare durable, three-member quorum queues for 3 vaccination partitions and sensor telemetry.
6. Start/rebuild API instances, workers, sensor processing, mock reminder worker and Nginx gateway.
7. Verify YSQL connectivity, three DB nodes, RF3, four RabbitMQ queues and gateway health.

**Never** use `docker compose down -v`, `docker volume prune`, or `docker system prune --volumes` during testing. They can delete examination evidence.

## Access points

- Gateway health `http://127.0.0.1:8080/health`
- Vaccination dashboard `http://127.0.0.1:8080/dashboard`
- Sensor dashboard `http://127.0.0.1:8080/sensors/dashboard`
- Existing direct API (diagnostics only) `http://127.0.0.1:8000/health`
- RabbitMQ UI `http://127.0.0.1:15672` (local mock user/password from `.env`)

## Important limitations / future verification

- The script was structurally reviewed; it must still be **executed on the user's Docker deployment**. A passing `-VerifyOnly` proves the running stack is healthy but **not** that a blank new laptop can be started successfully.
- True from-scratch reproducibility additionally requires a clean-machine demonstration after safely backing up all data. Do not reset the current laptop just to prove this.
- HTTP uses localhost without TLS. This is **not** encrypted transport. Describe the production TLS/mTLS plan and demonstrate TLS separately if required.
- Gateway availability tests observed one 504 timeout, then nine successful requests: document real outcomes rather than claiming no downtime.
- Running the script is not a substitute for Milestone 4 E1–E6 and D1 experiments, screenshots or source attribution.
- Per-process HTTP monitoring is not a cluster-wide latency benchmark.

## Student evidence checklist

Store a screenshot of the startup output, `docker compose ps`, queue listing, replication configuration, and both dashboards in `evidence/m3/`. Review and fill in `CONTRIBUTIONS.md`, `THIRD_PARTY.md`, and AI declarations personally, and record the Milestone 3 video **only after all requirements are verified**.
