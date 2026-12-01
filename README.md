# NIDH RabbitMQ cluster — first infrastructure checkpoint

**Scope:** A local teaching/development scaffold; NOT a complete examination prototype. It starts three independently stoppable RabbitMQ broker containers, forms a cluster, then declares three vaccination quorum queues plus a separate sensor queue.

## Steps on Windows (PowerShell in the VS Code terminal)

1. Extract files **into the NIDH_Project folder**. Keep the `scripts` subfolder intact.
2. Run `Copy-Item .env.example .env` and open `.env` to replace the two placeholder values (`RABBIT_PASS` and `RABBIT_COOKIE`) with private development-only values. Do not share this file or commit it.
3. Run `docker compose config -q` (validate the YAML).
4. Run `docker compose up -d rabbit1`, then `docker compose up -d rabbit2 rabbit3`.
5. Run `docker compose ps` and `docker compose exec rabbit1 rabbitmqctl cluster_status`.
6. The cluster-status output must show `rabbit@rabbit1`, `rabbit@rabbit2`, `rabbit@rabbit3` as running nodes. If it doesn't, don't proceed; show the output for troubleshooting.
7. Run `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup-queues.ps1`.
8. View RabbitMQ at http://localhost:15672 using the user/password from `.env`. The Queues page should show `vaccination.p0`, `vaccination.p1`, `vaccination.p2`, and `sensor.telemetry` with type quorum.

Do not expose the broker UI to the internet. Local HTTP and AMQP are intentionally not production TLS. Ports bind to localhost. Production security remains a separate implementation requirement.

## Useful checks

```powershell
docker compose ps
docker compose exec rabbit1 rabbitmqctl cluster_status
docker compose exec rabbit1 rabbitmqctl list_queues name type
docker compose logs --tail 80 rabbit2
```

## Stop safely (preserves volumes)

```powershell
docker compose stop
```

**Never use `docker compose down -v` unless you explicitly intend to delete all cluster data.** The exam requires reconciliation evidence and eventual secure deletion, so preserve data until that process is complete.

## Why quorum queues?

They replicate messages among the broker nodes. Publishing with confirmations and waiting for confirmed, routed durable acceptance supports Milestone 1's API acknowledgement contract. Declaring a quorum queue alone does **not** implement publisher confirmations; the API must do so later.

## Evidence / next step

Take a screenshot of `cluster_status` and the queue list, then add a short note of what happened. Once confirmed, add YugabyteDB and the FastAPI services.

## Attribution / AI declaration

This scaffold was prepared with AI assistance and must be listed in the milestone's AI-use declaration. Review, test, adapt, and be able to explain all configuration choices. The RabbitMQ official Docker image and its software licences must be listed in `THIRD_PARTY.md`.

Docs: https://www.rabbitmq.com/docs/cluster-formation ; https://www.rabbitmq.com/docs/quorum-queues
