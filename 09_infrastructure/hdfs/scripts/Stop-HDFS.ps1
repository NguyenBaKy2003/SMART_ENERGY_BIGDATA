$ErrorActionPreference = "Stop"

$Compose = Join-Path `
    $PSScriptRoot "..\docker-compose.yml"

docker compose -f $Compose stop

if ($LASTEXITCODE -ne 0) {
    throw "HDFS stop failed"
}

Write-Host "HDFS stopped - data volumes preserved" `
    -ForegroundColor Green