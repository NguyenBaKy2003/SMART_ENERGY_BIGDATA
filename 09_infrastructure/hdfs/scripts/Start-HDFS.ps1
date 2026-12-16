$ErrorActionPreference = "Stop"

$Compose = Join-Path `
    $PSScriptRoot "..\docker-compose.yml"

docker compose -f $Compose up -d

if ($LASTEXITCODE -ne 0) {
    throw "HDFS startup failed"
}

docker compose -f $Compose ps

Write-Host "HDFS containers started" `
    -ForegroundColor Green