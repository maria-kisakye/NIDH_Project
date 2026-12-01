$ErrorActionPreference='Stop'
$uri='http://127.0.0.1:8080/health'
Write-Host 'Testing the NIDH Nginx gateway with 12 GET /health requests...' -ForegroundColor Cyan
$upstreams=@()
for($i=1;$i -le 12;$i++){
  $resp=Invoke-WebRequest -UseBasicParsing -Uri $uri -TimeoutSec 12
  if($resp.StatusCode -ne 200){throw "Unexpected HTTP status $($resp.StatusCode)"}
  if($resp.Headers['X-NIDH-Routed-By'] -ne 'nginx'){throw 'Response did not include Nginx gateway marker'}
  $upstream=[string]$resp.Headers['X-NIDH-Upstream']
  $upstreams += $upstream
  Write-Host ("Request {0:D2}: HTTP {1} via {2}" -f $i,$resp.StatusCode,$upstream)
}
$distinct=@($upstreams | Sort-Object -Unique)
Write-Host ("Observed {0} distinct upstream IP(s): {1}" -f $distinct.Count,($distinct -join ', ')) -ForegroundColor Green
if($distinct.Count -lt 2) {
  Write-Warning 'One upstream observed; inspect gateway logs and api2 health before claiming load balancing.'
} else {
  Write-Host 'Verified: requests reached two distinct API addresses through Nginx.' -ForegroundColor Green
}
Write-Host 'No containers were stopped or changed by this test.'
