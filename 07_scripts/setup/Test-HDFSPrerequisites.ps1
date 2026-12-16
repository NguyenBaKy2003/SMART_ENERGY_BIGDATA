$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..").Path

Push-Location $Root

try {

    . "$Root\07_scripts\setup\Set-Environment.ps1"

    $Evidence = Join-Path $Root "06_tests\evidence\M14"

    New-Item -ItemType Directory -Path $Evidence -Force | Out-Null

    $Results = [ordered]@{}

    # 01. Docker

    $DockerVersion = docker --version

    if ($LASTEXITCODE -ne 0) {
        throw "Docker CLI unavailable"
    }

    $Results.Docker = $DockerVersion

    # 02. Docker Compose

    $ComposeVersion = docker compose version

    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose unavailable"
    }

    $Results.DockerCompose = $ComposeVersion

    # 03. Docker Engine

    $DockerOS = docker info --format '{{.OSType}}'

    if ($LASTEXITCODE -ne 0) {
        throw "Docker Engine not running"
    }

    if ($DockerOS -ne "linux") {
        throw "Switch Docker to Linux Containers"
    }

    $Results.DockerOS = $DockerOS

    # 04. Python

    $PythonVersion = python --version

    if ($LASTEXITCODE -ne 0) {
        throw "Python unavailable"
    }

    $Results.Python = $PythonVersion

    # 05. PySpark

    $SparkVersion = python -c "import pyspark; print(pyspark.__version__)"

    if ($LASTEXITCODE -ne 0) {
        throw "PySpark unavailable"
    }

    if ($SparkVersion -ne "3.5.3") {
        throw "Unexpected PySpark version: $SparkVersion"
    }

    $Results.PySpark = $SparkVersion

    # 06. Java

    $Java = $null

    if ($env:JAVA_HOME) {
        $Candidate = Join-Path $env:JAVA_HOME "bin\java.exe"
        if (Test-Path -LiteralPath $Candidate -PathType Leaf) {
            $Java = $Candidate
        }
    }

    if (-not $Java) {
        $Cmd = Get-Command java -CommandType Application -ErrorAction SilentlyContinue |
            Select-Object -First 1
        if ($Cmd) {
            $Java = $Cmd.Source
        }
    }

    if (-not $Java) {
        throw "Java not found (JAVA_HOME not set and java not in PATH)"
    }

    # java -version writes to stderr; with ErrorActionPreference=Stop that would
    # throw, so relax it only for this call.
    $PreviousErrorAction = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"

        $JavaVersion = @(
            & $Java -version 2>&1 |
                ForEach-Object { $_.ToString() }
        )

        $JavaExitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $PreviousErrorAction
    }

    if ($JavaExitCode -ne 0) {
        throw "Java version check failed"
    }

    $Results.JavaPath    = $Java
    $Results.JavaVersion = $JavaVersion[0]

    # 07. Hadoop native libraries

    if (-not $env:HADOOP_HOME) {
        throw "HADOOP_HOME is not set (check Set-Environment.ps1)"
    }

    $HadoopBin = Join-Path $env:HADOOP_HOME "bin"

    foreach ($File in @("winutils.exe", "hadoop.dll")) {

        if (-not (Test-Path -LiteralPath (Join-Path $HadoopBin $File))) {
            throw "Missing Hadoop native file: $File"
        }

    }

    $Results.HadoopHome = $env:HADOOP_HOME

    # 08. HDFS port availability

    $Ports = @(9000, 9870, 9864, 9866, 9867)

    $PortResults = @()

    foreach ($Port in $Ports) {

        $Connection = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue

        $PortStatus = if ($Connection) { "IN_USE" } else { "FREE" }

        $PortResults += [PSCustomObject]@{
            Port   = $Port
            Status = $PortStatus
        }

    }

    $Results.Ports = $PortResults

    $BusyPorts = @($PortResults | Where-Object Status -eq "IN_USE")

    $Results.CheckedAt = Get-Date -Format "yyyy-MM-dd HH:mm:ss"

    $Results.Status = if ($BusyPorts.Count -eq 0) { "PASS" } else { "REVIEW_REQUIRED" }

    $Results |
        ConvertTo-Json -Depth 8 |
        Set-Content "$Evidence\prerequisites.json" -Encoding UTF8

    Write-Host ""
    Write-Host "===== ENVIRONMENT ====="

    $Results | Format-List

    Write-Host ""
    Write-Host "===== HDFS PORTS ====="

    $PortResults | Format-Table -AutoSize

    if ($BusyPorts.Count -gt 0) {
        throw "Some HDFS ports are already in use"
    }

    Write-Host "M14_01_PREREQUISITES_PASS" -ForegroundColor Green

}
finally {

    Pop-Location

}