$ErrorActionPreference = "Stop"

$Root = (Resolve-Path (
    Join-Path $PSScriptRoot "..\.."
)).Path

Set-Location $Root

$JavaHome = "C:\Program Files\Eclipse Adoptium\jdk-11.0.32.101-hotspot"

$PythonExe = Join-Path $Root ".venv\Scripts\python.exe"

if (-not (Test-Path "$JavaHome\bin\java.exe")) {
    throw "Java 11 not found."
}

if (-not (Test-Path $PythonExe)) {
    throw "Python virtual environment not found."
}

$env:JAVA_HOME = $JavaHome

$env:Path = "$JavaHome\bin;$env:Path"

$env:PYSPARK_PYTHON = $PythonExe

$env:PYSPARK_DRIVER_PYTHON = $PythonExe

$env:SPARK_LOCAL_IP = "127.0.0.1"

$env:PYTHONUTF8 = "1"

$env:SMART_ENERGY_ROOT = $Root

. (Join-Path $Root ".venv\Scripts\Activate.ps1")

Write-Host ""
Write-Host "============================================" -ForegroundColor Cyan
Write-Host " SMART ENERGY BIG DATA - ENVIRONMENT"
Write-Host "============================================" -ForegroundColor Cyan

Write-Host "Project : $Root"
Write-Host "Java    : $env:JAVA_HOME"
Write-Host "Python  : $env:PYSPARK_PYTHON"

python --version

java -version

python -c "import pyspark; print('PySpark:', pyspark.__version__)"

if ($LASTEXITCODE -ne 0) {
    throw "PySpark import failed."
}

Write-Host ""
Write-Host "M01_02_ENVIRONMENT_PASS" -ForegroundColor Green
