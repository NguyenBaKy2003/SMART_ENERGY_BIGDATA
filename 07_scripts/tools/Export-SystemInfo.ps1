$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Output = Join-Path `
    $Root "06_tests\evidence\final"

New-Item `
    -ItemType Directory `
    -Path $Output `
    -Force | Out-Null

$CPU = Get-CimInstance Win32_Processor
$Computer = Get-CimInstance Win32_ComputerSystem
$OS = Get-CimInstance Win32_OperatingSystem

$SystemInfo = [ordered]@{
    Project = "SMART_ENERGY_BIGDATA"
    Version = "1.0.0"
    ExportedAt = Get-Date -Format "yyyy-MM-dd HH:mm:ss"

    OperatingSystem = $OS.Caption

    Processor = $CPU.Name

    PhysicalCores = $CPU.NumberOfCores

    LogicalProcessors = $CPU.NumberOfLogicalProcessors

    MemoryGB = [math]::Round(
        $Computer.TotalPhysicalMemory / 1GB, 2
    )

    Python = (
        & "$Root\.venv\Scripts\python.exe" --version
    )

    JavaHome = $env:JAVA_HOME

    HadoopHome = $env:HADOOP_HOME

    SparkMode = "Local Mode"
}

$SystemInfo |
    ConvertTo-Json -Depth 5 |
    Set-Content `
        "$Output\system_information.json" `
        -Encoding UTF8

$SystemInfo

& "$Root\.venv\Scripts\python.exe" -m pip freeze |
    Set-Content `
        "$Output\installed_dependencies.txt" `
        -Encoding UTF8

if ($LASTEXITCODE -ne 0) {
    throw "Dependency export failed"
}

Write-Host "M13_03_SYSTEM_INFO_PASS" `
    -ForegroundColor Green