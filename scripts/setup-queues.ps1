$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $root '.env'
if (-not (Test-Path $envFile)) { throw 'Missing .env. Copy .env.example and edit it first.' }
$settings = @{}
Get-Content $envFile | ForEach-Object {
    if ($_ -match '^\s*([A-Z_]+)\s*=\s*(.*)\s*$') {
        $settings[$matches[1]] = $matches[2].Trim().Trim('"')
    }
}
$user = $settings['RABBIT_USER']
$pass = $settings['RABBIT_PASS']
if (-not $user -or -not $pass) { throw 'RABBIT_USER and RABBIT_PASS must be configured in .env' }
$auth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${user}:${pass}"))
$headers = @{ Authorization = "Basic $auth" }
$body = @{
    durable = $true
    auto_delete = $false
    arguments = @{
        'x-queue-type' = 'quorum'
        'x-quorum-initial-group-size' = 3
    }
} | ConvertTo-Json -Depth 4

foreach ($q in @('vaccination.p0', 'vaccination.p1', 'vaccination.p2', 'sensor.telemetry')) {
    $url = "http://localhost:15672/api/queues/%2F/$q"
    Invoke-RestMethod -Method Put -Uri $url -Headers $headers -ContentType 'application/json' -Body $body | Out-Null
    Write-Host "Declared quorum queue: $q"
}

Write-Host "`nQueue metadata (members should list three RabbitMQ nodes):"
foreach ($q in @('vaccination.p0', 'vaccination.p1', 'vaccination.p2')) {
    $info = Invoke-RestMethod -Uri "http://localhost:15672/api/queues/%2F/$q" -Headers $headers
    Write-Host ("{0}: type={1}; members={2}" -f $info.name, $info.type, ($info.members -join ', '))
}
