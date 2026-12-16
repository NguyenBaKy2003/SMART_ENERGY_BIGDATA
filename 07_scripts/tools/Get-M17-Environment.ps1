$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..").Path

$Evidence = Join-Path $Root "06_tests\evidence\M17"

New-Item -ItemType Directory -Path $Evidence -Force | Out-Null

$Cpu      = Get-CimInstance Win32_Processor
$Computer = Get-CimInstance Win32_ComputerSystem
$OS       = Get-CimInstance Win32_OperatingSystem

$Python = Join-Path $Root ".venv\Scripts\python.exe"

if (-not (Test-Path -LiteralPath $Python)) {
    throw "Python environment not found"
}

$PythonVersion = & $Python --version

if ($LASTEXITCODE -ne 0) {
    throw "Python unavailable"
}

$SparkVersion = & $Python -c "import pyspark; print(pyspark.__version__)"

if ($LASTEXITCODE -ne 0) {
    throw "PySpark unavailable"
}

# --- Java -------------------------------------------------------------------
# java -version writes to stderr. In Windows PowerShell 5.1, "2>&1" turns each
# stderr line into an ErrorRecord, which throws under ErrorActionPreference=Stop.
# So relax it only around this call, then restore it and check the exit code.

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

# --- Docker / Hadoop ----------------------------------------------------------

$DockerVersion = docker info --format '{{.ServerVersion}}'

if ($LASTEXITCODE -ne 0) {
    throw "Docker Engine unavailable"
}

$DockerJson = docker info --format '{{json .}}'

if ($LASTEXITCODE -ne 0) {
    throw "Docker information unavailable"
}

$DockerResources = $DockerJson | ConvertFrom-Json

$HadoopVersion = docker exec smart-energy-namenode hdfs version

if ($LASTEXITCODE -ne 0) {
    throw "Hadoop unavailable"
}

$SafeMode = docker exec smart-energy-namenode hdfs dfsadmin -safemode get

if ($LASTEXITCODE -ne 0 -or ($SafeMode -join "`n") -notmatch "Safe mode is OFF") {
    throw "HDFS is not ready"
}

foreach ($Port in @(9000, 9866)) {

    $Open = Test-NetConnection -ComputerName localhost -Port $Port -InformationLevel Quiet -WarningAction SilentlyContinue

    if (-not $Open) {
        throw "HDFS port unavailable: $Port"
    }

}

# --- Summary ------------------------------------------------------------------

$Summary = [PSCustomObject]@{

    module             = "M17.02"

    operating_system   = $OS.Caption
    os_version         = $OS.Version

    cpu                = @($Cpu.Name)
    physical_cores     = ($Cpu | Measure-Object NumberOfCores -Sum).Sum
    logical_processors = ($Cpu | Measure-Object NumberOfLogicalProcessors -Sum).Sum

    total_ram_gib      = [math]::Round($Computer.TotalPhysicalMemory / 1GB, 2)
    available_ram_gib  = [math]::Round($OS.FreePhysicalMemory * 1KB / 1GB, 2)

    python_version     = $PythonVersion
    pyspark_version    = $SparkVersion
    java_path          = $Java
    java_version       = @($JavaVersion)

    docker_version     = $DockerVersion
    docker_cpus        = $DockerResources.NCPU
    docker_memory_gib  = [math]::Round($DockerResources.MemTotal / 1GB, 2)

    hadoop_version     = @($HadoopVersion)

    spark_master       = "local[4]"
    driver_memory      = "2g"
    shuffle_partitions = 16

    hdfs_ready         = $true

    checked_at_utc     = (Get-Date).ToUniversalTime().ToString("o")

    status             = "PASS"

}

$Summary |
    ConvertTo-Json -Depth 10 |
    Set-Content "$Evidence\machine_environment.json" -Encoding UTF8

$Summary | Format-List

Write-Host "M17_02_MACHINE_ENVIRONMENT_PASS" -ForegroundColor Green