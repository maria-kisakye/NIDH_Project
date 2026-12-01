# NIDH single-command, non-destructive startup and verification (PowerShell 5.1+).
# From the NIDH_Project root: powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-NIDH.ps1
# Options: -VerifyOnly (read-only checks), -Rebuild (rebuild app images).
# Synthetic local prototype only; no real health records or credentials.
[CmdletBinding()]
param([switch]$VerifyOnly, [switch]$Rebuild)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$root = (Resolve-Path -LiteralPath $root).Path
$files = @('compose.yaml', 'compose.yugabyte.yaml', 'compose.app.yaml',
           'compose.sensors.yaml', 'compose.m3control.yaml',
           'compose.reminders.yaml', 'compose.gateway.yaml', 'compose.conflicts.yaml')
$schemas = @('db/schema.sql', 'db/sensor_schema.sql', 'db/annex_b_migration.sql',
             'db/read_audit_schema.sql', 'db/reminder_schema.sql', 'db/conflicts_schema.sql')
$compose = @()
foreach ($file in $files) {
    if (-not (Test-Path -LiteralPath (Join-Path $root $file) -PathType Leaf)) {
        throw "Missing required Compose file: $file. This script requires the installed extensions."
    }
    $compose += @('-f', $file)
}
foreach ($file in $schemas) {
    if (-not (Test-Path -LiteralPath (Join-Path $root $file) -PathType Leaf)) {
        throw "Missing required SQL file: $file"
    }
}

function Assert-Exit([string] $Description) {
    if ($LASTEXITCODE -ne 0) { throw "$Description failed with exit code $LASTEXITCODE" }
}
function Run-Compose([string[]] $DockerArgs) {
    & docker compose @compose @DockerArgs
    Assert-Exit "docker compose $($DockerArgs -join ' ')"
}
function Get-RandomHex([int] $Count = 24) {
    $bytes = New-Object 'System.Byte[]' $Count
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    return ([BitConverter]::ToString($bytes)).Replace('-','').ToLowerInvariant()
}
function Prepare-Environment {
    $envFile = Join-Path $root '.env'
    $fresh = -not (Test-Path -LiteralPath $envFile)
    if ($fresh) {
        $example = Join-Path $root '.env.example'
        if (-not (Test-Path -LiteralPath $example)) { throw 'Missing .env and .env.example' }
        $defaults = Get-Content -LiteralPath $example -Raw
        $defaults = [regex]::Replace($defaults, '(?m)^RABBIT_PASS=.*$', ('RABBIT_PASS=' + (Get-RandomHex 24)))
        $defaults = [regex]::Replace($defaults, '(?m)^RABBIT_COOKIE=.*$', ('RABBIT_COOKIE=' + (Get-RandomHex 24)))
        [System.IO.File]::WriteAllText($envFile, $defaults, ([System.Text.UTF8Encoding]::new($false)))
        Write-Host 'Created local .env with new private mock credentials (not displayed).'
    }
    $text = Get-Content -LiteralPath $envFile -Raw
    foreach ($name in @('RABBIT_USER', 'RABBIT_PASS', 'RABBIT_COOKIE')) {
        if ($text -notmatch "(?m)^\s*$name=\S+") { throw "Missing nonempty $name in .env" }
    }
    $newLines = @()
    if ($text -notmatch '(?m)^\s*NIDH_NATIONAL_KEY=\S+') { $newLines += 'NIDH_NATIONAL_KEY=' + (Get-RandomHex 24) }
    if ($text -notmatch '(?m)^\s*NIDH_DISTRICT_KEY=\S+') { $newLines += 'NIDH_DISTRICT_KEY=' + (Get-RandomHex 24) }
    if ($text -notmatch '(?m)^\s*NIDH_DISTRICT_ID=\S+') { $newLines += 'NIDH_DISTRICT_ID=SYN-D001' }
    if ($newLines.Count -gt 0) {
        Add-Content -LiteralPath $envFile -Value ("`n" + ($newLines -join "`n"))
        Write-Host 'Added missing private synthetic read roles to .env (keys not displayed).'
    }
    $gitignore = Join-Path $root '.gitignore'
    if (-not (Test-Path -LiteralPath $gitignore)) { [IO.File]::WriteAllText($gitignore, '') }
    $ignoreText = Get-Content -LiteralPath $gitignore -Raw
    foreach ($rule in @('.env', 'artifacts/', '*.sqlite3', 'evidence/m4/annex_c_logs/')) {
        if (($ignoreText -split '\r?\n') -notcontains $rule) { Add-Content -LiteralPath $gitignore -Value $rule }
    }
}
function Init-NewDbVolumes {
    # NEVER touch existing volumes: they can contain the student's only evidence.
    $image = 'yugabytedb/yugabyte:2026.1.3.1-b6'
    $volumes = @(& docker volume ls '--format' '{{.Name}}')
    Assert-Exit 'Inspect existing Docker volumes'
    foreach ($node in @('yb1', 'yb2', 'yb3')) {
        $vol = 'nidh_' + $node + '_data'
        if ($volumes -contains $vol) {
            Write-Host "Preserving existing DB volume: $vol"
            continue
        }
        & docker volume create $vol | Out-Null
        Assert-Exit "Create fresh volume $vol"
        Write-Host "Preparing ownership for NEW empty database volume $vol"
        & docker run --rm --user root -v "${vol}:/mnt/ybdata" --entrypoint sh $image -c 'chown -R yugabyte:yugabyte /mnt/ybdata'
        Assert-Exit "Prepare new empty volume $vol"
    }
}
function Wait-For([string] $Label, [scriptblock] $Check, [int] $Attempts = 100, [int] $PauseSeconds = 3) {
    for ($i = 1; $i -le $Attempts; $i++) {
        $ok = $false
        try { $ok = [bool](& $Check) } catch { $ok = $false }
        if ($ok) { Write-Host "Ready: $Label" -ForegroundColor Green; return }
        Start-Sleep -Seconds $PauseSeconds
    }
    throw "Startup check failed: $Label. Review Docker logs; database volumes have NOT been deleted."
}
function Check-Ysql {
    try {
        $result = & docker compose @compose exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -t -A -c 'SELECT 1' 2>&1
        return ($LASTEXITCODE -eq 0 -and (($result -join ' ') -match '\b1\b'))
    } catch { return $false }
}
function Check-ThreeNodes {
    try {
        $result = & docker compose @compose exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -t -A -c 'SELECT COUNT(*) FROM yb_servers()' 2>&1
        return ($LASTEXITCODE -eq 0 -and (($result -join ' ').Trim() -match '^3$'))
    } catch { return $false }
}
function Check-Health {
    try {
        $resp = Invoke-RestMethod -Uri 'http://127.0.0.1:8080/health' -TimeoutSec 5
        return ($resp.status -eq 'ok')
    } catch { return $false }
}
function Verify-System {
    Wait-For 'YugabyteDB YSQL query' ${function:Check-Ysql} 15 2
    Wait-For 'Three visible YugabyteDB nodes' ${function:Check-ThreeNodes} 15 2
    Wait-For 'Gateway /health HTTP 200' ${function:Check-Health} 15 2
    $cfg = & docker compose @compose exec -T yb1 bin/yb-admin --master_addresses yb1:7100,yb2:7100,yb3:7100 get_universe_config
    Assert-Exit 'Read YugabyteDB replication configuration'
    $obj = ($cfg -join "`n") | ConvertFrom-Json
    $replicas = [int]$obj.replicationInfo.liveReplicas.numReplicas
    if ($replicas -ne 3) { throw "Expected RF=3, observed $replicas" }
    Write-Host "Replication factor: $replicas (local single-zone topology)." -ForegroundColor Green
    $queues = & docker compose @compose exec -T rabbit1 rabbitmqctl list_queues name type
    Assert-Exit 'Read RabbitMQ queue list'
    $queueText = $queues -join "`n"
    foreach ($q in @('vaccination.p0','vaccination.p1','vaccination.p2','sensor.telemetry')) {
        if ($queueText -notmatch [regex]::Escape($q)) { throw "Missing required RabbitMQ queue: $q" }
    }
    Write-Host 'RabbitMQ: three vaccination partitions and one sensor queue exist.' -ForegroundColor Green
    Write-Host 'Gateway: http://127.0.0.1:8080/health'
    Write-Host 'Vaccination dashboard: http://127.0.0.1:8080/dashboard'
    Write-Host 'Sensor dashboard: http://127.0.0.1:8080/sensors/dashboard'
    Run-Compose -DockerArgs @('ps')
}

Push-Location $root
try {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Docker command not found' }
    & docker info '--format' '{{.NCPU}}' | Out-Null
    Assert-Exit 'Docker Engine preflight'
    if ($VerifyOnly) {
        if (-not (Test-Path -LiteralPath (Join-Path $root '.env'))) { throw 'Missing .env' }
        Run-Compose -DockerArgs @('config','-q')
        Verify-System
        Write-Host 'VERIFY-ONLY PASS: no services, schemas or credentials changed.' -ForegroundColor Green
        return
    }
    Prepare-Environment
    Run-Compose -DockerArgs @('config','-q')
    Init-NewDbVolumes
    Write-Host 'Starting RabbitMQ and first YugabyteDB node...'
    Run-Compose -DockerArgs @('up','-d','rabbit1','rabbit2','rabbit3','yb1')
    Wait-For 'First YugabyteDB YSQL node' ${function:Check-Ysql} 100 3
    Run-Compose -DockerArgs @('up','-d','yb2','yb3')
    Wait-For 'Three visible YugabyteDB nodes' ${function:Check-ThreeNodes} 100 3
    Write-Host 'Applying idempotent database schemas (no DROP and no DELETE)...'
    foreach ($sql in $schemas) {
        Write-Host "Schema: $sql"
        Get-Content -LiteralPath (Join-Path $root $sql) -Raw |
          & docker compose @compose exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -v ON_ERROR_STOP=1
        Assert-Exit "Apply $sql"
    }
    Write-Host 'Declaring replicated RabbitMQ quorum queues...'
    & powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $root 'scripts\setup-queues.ps1')
    Assert-Exit 'Quorum queue setup'
    if ($Rebuild) {
        Run-Compose -DockerArgs @('up','-d','--build')
    } else {
        Run-Compose -DockerArgs @('up','-d')
    }
    Verify-System
    Write-Host 'NIDH STARTUP VERIFIED. No volumes or data were destroyed.' -ForegroundColor Green
} finally { Pop-Location }
