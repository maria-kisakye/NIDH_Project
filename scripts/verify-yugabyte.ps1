$ErrorActionPreference = 'Stop'
$compose = @('-f', 'compose.yaml', '-f', 'compose.yugabyte.yaml')
Write-Host '=== YugabyteDB containers ==='
& docker compose @compose ps yb1 yb2 yb3
if ($LASTEXITCODE -ne 0) { throw 'Could not list YugabyteDB containers.' }
Write-Host "`n=== YSQL cluster nodes ==="
& docker compose @compose exec -T yb1 bin/ysqlsh -h yb1 -c 'SELECT host, node_type FROM yb_servers();'
if ($LASTEXITCODE -ne 0) { throw 'YSQL query failed. Check node logs.' }
Write-Host "`n=== Database replication setting ==="
& docker compose @compose exec -T yb1 bin/ysqlsh -h yb1 -c "SELECT name, setting FROM pg_settings WHERE name = 'yb_default_replica_count';"
Write-Host 'If this last setting is absent, verify replication using the tablet/server administration view after cluster formation.'
