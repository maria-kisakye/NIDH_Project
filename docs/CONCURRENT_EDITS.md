# NIDH E6 concurrent edit extension — installation and verification

This is an additive, **synthetic-only**, two-role-isolated demonstration. It does NOT replace existing vaccination ingestion or workers. It adds a protected correction API and two tables. No real patient, phone number or SMS is used.

## Preconditions

- Existing NIDH_Project with `Start-NIDH.ps1`, `api.py`, API2, gateway, .env, and the previously verified 14 containers.
- DO NOT run `docker compose down -v`, prune volumes, or replace your current code with an old starter ZIP.

## Install, in PowerShell at NIDH_Project root

```powershell
$zip=Join-Path $HOME 'Downloads\NIDH_ConcurrentEdits_v1.zip'
$unpack=Join-Path $env:TEMP 'NIDH_ConcurrentEdits_v1'
Expand-Archive -LiteralPath $zip -DestinationPath $unpack -Force
powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $unpack 'NIDH_ConcurrentEdits_v1\Install-ConcurrentEdits.ps1') -ProjectRoot (Get-Location).Path
```

Additive database schema:

```powershell
Get-Content .\db\conflicts_schema.sql -Raw | docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -v ON_ERROR_STOP=1
```

Single-start automation is updated to include new Compose and schema files, so this extension stays installed after restarts. To rebuild only the two APIs:

```powershell
$g=@($f + @('-f','compose.conflicts.yaml'))
docker compose @g config -q
docker compose @g up -d --build api api2
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1 -VerifyOnly
```

## Prepare synthetic base records (100 different children)

```powershell
py .\scripts\annex_b_client.py --count 100 --seed 61 --k 20 --url http://127.0.0.1:8080
```

Ensure `COMPLETED: 100 / 100 {'stored': 100}`. If different (duplicates/other failures), do not run edits until investigated.

## Small concurrent test followed by full exam E6 conflict test

```powershell
py .\scripts\test_concurrent_edits.py --children 10
py .\scripts\test_concurrent_edits.py --children 100
```

Every distinct child gets two versioned edits **started concurrently in the same wave**. Version 2 must win for every child, irrespective of arrival/commit ordering. Retrying the same script reuses stable edit IDs.

Inspect tables (without revealing the private editor key):

```powershell
docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -c "SELECT logical_clock,COUNT(*) FROM vaccination_edit_current GROUP BY logical_clock;"
docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -c "SELECT result,COUNT(*) FROM vaccination_edit_events GROUP BY result;"
```

## Design rationale

The original vaccination row is **immutable**. An auditable correction overlay changes only the synthetic vial batch number. Both incoming edits are stored in `vaccination_edit_events`, and the winner is the highest `(logical_clock, edit_id)` tuple. The database evaluates this in an atomic conditional UPSERT. Clock drift in `device_ts` does not determine the winner. Distinct edit IDs are idempotent, and retries handle database serialization/deadlock conflicts. The protected effective-record read endpoint returns the original and effective batch number.

This demonstrates deterministic conflict resolution on *one type of editable field*; it does not provide general clinical record editing or solve all data consistency concerns. The result must be tested on the laptop before claiming exam E6 compliance.

## Security and operational notes

Only a new **synthetic mock editor** key in `.env` may access these endpoints; API2 uses the same key. Never send real patient identifiers or production health data. API is HTTP on localhost:8080: TLS is not enabled in this extension and remains an explicitly outstanding prototype limitation.

For troubleshooting:

```powershell
docker compose @g logs --tail 80 api api2
```

The test writes append-only requests to `evidence/m4/conflicts/edit_requests.jsonl`.
