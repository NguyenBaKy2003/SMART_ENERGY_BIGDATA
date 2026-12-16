
$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..\..").Path

$Evidence = Join-Path $Root "06_tests\evidence\M14"

New-Item -ItemType Directory -Path $Evidence -Force | Out-Null

Write-Host "======================================"
Write-Host " SMART ENERGY - HDFS HEALTH CHECK"
Write-Host "======================================"

$Containers = @(
    "smart-energy-namenode",
    "smart-energy-datanode"
)

# 01. Container status

foreach ($Container in $Containers) {

    $Running = docker inspect --format '{{.State.Running}}' $Container

    if ($LASTEXITCODE -ne 0 -or $Running -ne "true") {
        throw "Container not running: $Container"
    }

    Write-Host "[PASS] $Container" -ForegroundColor Green
}

# 02. Port mappings

docker port smart-energy-namenode
docker port smart-energy-datanode

# 03. NameNode RPC

$Rpc = Test-NetConnection -ComputerName localhost -Port 9000 -InformationLevel Quiet -WarningAction SilentlyContinue

if (-not $Rpc) {
    throw "NameNode RPC unavailable"
}

Write-Host "[PASS] NameNode RPC" -ForegroundColor Green

# 04. DataNode transfer

$Transfer = Test-NetConnection -ComputerName localhost -Port 9866 -InformationLevel Quiet -WarningAction SilentlyContinue

if (-not $Transfer) {
    throw "DataNode transfer unavailable"
}

Write-Host "[PASS] DataNode Transfer" -ForegroundColor Green

# 05. Safe mode

$SafeMode = docker exec smart-energy-namenode hdfs dfsadmin -safemode get

if ($LASTEXITCODE -ne 0 -or "$SafeMode" -notmatch "Safe mode is OFF") {
    throw "HDFS safe mode check failed"
}

Write-Host "[PASS] Safe mode OFF" -ForegroundColor Green

# 06. DataNode report

$Report = docker exec smart-energy-namenode hdfs dfsadmin -report

if ($LASTEXITCODE -ne 0) {
    throw "HDFS report failed"
}

$ReportText = $Report -join "`n"

$Report | Set-Content "$Evidence\hdfs_dfsadmin_report.txt" -Encoding UTF8

if ($ReportText -notmatch 'Live datanodes \(1\)') {
    throw "Expected exactly one Live DataNode"
}

Write-Host "[PASS] Live DataNode = 1" -ForegroundColor Green

# 07. HDFS filesystem check

$Fsck = docker exec smart-energy-namenode hdfs fsck /smart_energy/tests

if ($LASTEXITCODE -ne 0) {
    throw "HDFS FSCK command failed"
}

$FsckText = $Fsck -join "`n"

$Fsck | Set-Content "$Evidence\hdfs_fsck_report.txt" -Encoding UTF8

if ($FsckText -notmatch 'Status:\s+HEALTHY') {
    throw "HDFS filesystem is not healthy"
}

if ($FsckText -notmatch 'Under-replicated blocks:\s+0\b') {
    throw "Under-replicated blocks detected"
}

Write-Host "[PASS] HDFS filesystem HEALTHY" -ForegroundColor Green

# 08. Data Lake directories

$Directories = @(
    "raw",
    "reference",
    "bronze",
    "silver",
    "gold",
    "quarantine",
    "streaming",
    "benchmarks",
    "tests"
)

foreach ($Directory in $Directories) {

    docker exec smart-energy-namenode hdfs dfs -test -d "/smart_energy/$Directory"

    if ($LASTEXITCODE -ne 0) {
        throw "Missing directory: $Directory"
    }

    Write-Host "[PASS] $Directory" -ForegroundColor Green
}

# 09. Export summary

$Summary = [ordered]@{
    project          = "SMART_ENERGY_BIGDATA"
    module           = "M14"
    hdfs_uri         = "hdfs://localhost:9000"
    namenode_running = $true
    datanode_running = $true
    live_datanodes   = 1
    safe_mode        = "OFF"
    filesystem       = "HEALTHY"
    directories      = $Directories.Count
    checked_at       = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    status           = "PASS"
}

$Summary |
    ConvertTo-Json -Depth 5 |
    Set-Content "$Evidence\hdfs_health_summary.json" -Encoding UTF8

Write-Host ""
Write-Host "M14_HDFS_HEALTH_PASS" -ForegroundColor Green