# NIDH technology map — design versus running prototype

Only claim "implemented" for components you have personally run and verified.

| Layer | Design choice | Actual status (1 Dec 2026) | Next required evidence |
|---|---|---|---|
| Local orchestration | Docker Desktop / Compose (Windows WSL 2) | Verified by user | One repeatable `scripts/nidh.ps1 start` |
| Ingestion | FastAPI | Verified fresh HTTP 202 for batch SYN-BATCH-45-20 | Revised Annex B-compatible generator, p95 latency |
| Message durability | RabbitMQ 3 brokers, 3 quorum queues, sensor queue | Cluster + queue membership verified | Kill broker, publisher ACK-to-DB reconciliation |
| Processing | Three Python vaccination workers | Verified stored/rejected batches | Mid-batch worker kill/recovery |
| Operational DB | YugabyteDB 3 nodes | `yb_servers()` returned 3 rows | Verify RF=3, fault and partition response |
| Read model | `district_coverage` preaggregation | Verified basic dashboard | dashboard freshness, read p95, roles/audit |
| Sensor isolation | Dedicated queue, worker and mock alerts | STAGED ONLY, not running | sensor API 202, stored readings, mock alerts |
| Traffic gateway | Nginx | NOT BUILT | Add after sensor/security and examine API failover |
| Cache | Pre-aggregated read model local; Valkey proposed for production | Local preaggregation implemented; Valkey NOT RUNNING | Describe as deliberate permitted equivalent |
| Analytics | DuckDB / Parquet design | NOT BUILT | Clarify whether needed in tested local prototype |
| Monitoring | Basic JSON /metrics | Limited | Collect timestamped throughput/error/queue lag/p50/p95/p99/resource logs |
| Generator | Simple smoke-test client | Not Annex B compliant | Use UUIDv4, allowed vaccines, F/D IDs, timestamps, 1KB payload, sent/ACK logs |
| Security | TLS, district/national roles, read audit | NOT BUILT | Implement mandatory Annex B controls, identify local TLS limits |
| Automation | GitHub Actions / CI | NOT BUILT | Document deferred production CI or add lightweight tests |
| Faults | Docker kill/stop commands | NOT YET TESTED | Perform actual E4, E5, D1 testing |

Never suggest that a three-container simulation on one laptop proves site-level disaster resilience.
