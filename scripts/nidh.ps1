# One entrypoint for the existing NIDH Compose project.
# It DOES NOT delete volumes or perform a destructive reset.
param(
  [ValidateSet('validate','status','start','stop','logs','sensor-status','start-sensors')]
  [string]$Action='status'
)
$ErrorActionPreference='Stop'
$projectRoot=Split-Path -Parent $PSScriptRoot
Push-Location $projectRoot
try {
    $core=@('-f','compose.yaml','-f','compose.yugabyte.yaml','-f','compose.app.yaml')
    $sensors=@('-f','compose.yaml','-f','compose.yugabyte.yaml','-f','compose.app.yaml','-f','compose.sensors.yaml')
    switch($Action) {
       'validate' { & docker compose @sensors config -q; if($LASTEXITCODE -ne 0){throw 'Compose validation failed'}; Write-Host 'Combined Compose syntax valid.' }
       'status' { & docker compose @core ps }
       'start' { & docker compose @core up -d; if($LASTEXITCODE -ne 0){throw 'Docker Compose failed'} }
       'stop' { & docker compose @core stop; if($LASTEXITCODE -ne 0){throw 'Docker Compose stop failed'} }
       'logs' { & docker compose @core logs --tail 80 api worker0 worker1 worker2 }
       'sensor-status' { & docker compose @sensors ps }
       'start-sensors' {
           $apiPath=Join-Path $projectRoot 'app\nidh\api.py'
           if (-not (Select-String -Path $apiPath -SimpleMatch 'app.include_router(sensor_router)' -Quiet)) {
              throw 'Sensor router not registered. Complete the sensor activation step in docs\NEXT_STEPS.md first.'
           }
           & docker compose @sensors config -q
           if($LASTEXITCODE -ne 0){throw 'Combined configuration invalid'}
           & docker compose @sensors up -d --build api sensor_worker
           if($LASTEXITCODE -ne 0){throw 'Sensor startup failed'}
       }
    }
} finally { Pop-Location }
