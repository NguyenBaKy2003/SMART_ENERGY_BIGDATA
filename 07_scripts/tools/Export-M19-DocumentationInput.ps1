$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot\..\..").Path

$Release = Join-Path $Root "10_release"

$Stamp = Get-Date -Format "yyyyMMdd_HHmmss"

$Stage = Join-Path $Release "M19_DOC_INPUT_$Stamp"

New-Item -ItemType Directory -Path $Stage -Force | Out-Null

# 01. Source code and configuration

$Folders = @(
    "01_docs",
    "02_config",
    "03_src",
    "05_dashboard",
    "06_tests\unit",
    "06_tests\integration",
    "06_tests\performance",
    "07_scripts",
    "09_infrastructure"
)

foreach ($Folder in $Folders) {

    $Source = Join-Path $Root $Folder

    if (-not (Test-Path -LiteralPath $Source)) {
        continue
    }

    $Target = Join-Path $Stage $Folder

    robocopy $Source $Target /E /R:1 /W:1 /XD __pycache__ .pytest_cache .venv delivery /XF *.pyc *.pyo *.bak* *.zip *.env .env .env.* /NFL /NDL /NJH /NJS

    if ($LASTEXITCODE -ge 8) {
        throw "Copy failed: $Folder"
    }

    Write-Host "[PASS] $Folder"
}

# 02. Acceptance evidence and benchmark metrics

foreach ($Module in @("M13", "M14", "M15", "M16", "M17", "M18", "M19")) {

    $Source = Join-Path $Root "06_tests\evidence\$Module"

    if (-not (Test-Path -LiteralPath $Source)) {
        continue
    }

    $Target = Join-Path $Stage "06_tests\evidence\$Module"

    New-Item -ItemType Directory -Path $Target -Force | Out-Null

    Get-ChildItem -LiteralPath $Source -File |
        Where-Object { $_.Extension -in @(".json", ".csv", ".txt", ".md") } |
        Copy-Item -Destination $Target

    Write-Host "[PASS] Evidence $Module"
}

# 03. Root project documents

foreach ($Name in @(
    "README.md",
    "requirements.txt",
    "requirements-dev.txt",
    "pyproject.toml",
    ".gitignore",
    "LICENSE",
    "CHANGELOG.md"
)) {

    $Source = Join-Path $Root $Name

    if (Test-Path -LiteralPath $Source -PathType Leaf) {
        Copy-Item -LiteralPath $Source -Destination $Stage
    }
}

# 04. Git information

Push-Location $Root

try {

    git log --oneline --all | Set-Content "$Stage\git_history.txt" -Encoding UTF8
    if ($LASTEXITCODE -ne 0) { throw "git log failed" }

    git status --short | Set-Content "$Stage\git_status.txt" -Encoding UTF8
    if ($LASTEXITCODE -ne 0) { throw "git status failed" }

    git tag --list | Set-Content "$Stage\git_tags.txt" -Encoding UTF8
    if ($LASTEXITCODE -ne 0) { throw "git tag failed" }

} finally {
    Pop-Location
}

# 05. Source inventory for verification

$Inventory = @(
    Get-ChildItem -LiteralPath $Stage -Recurse -File -Force |
        ForEach-Object {

            [PSCustomObject]@{
                relative_path = $_.FullName.Substring($Stage.Length + 1).Replace("\", "/")
                size_bytes    = $_.Length
                sha256        = (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
            }
        }
)

$Inventory |
    Export-Csv "$Stage\documentation_input_inventory.csv" -NoTypeInformation -Encoding UTF8

# 06. Check filenames before packaging

$SensitivePattern = '(^\.env($|\.)|credential|secret|private.key|\.pem$|\.pfx$)'

$Suspicious = @(
    Get-ChildItem -LiteralPath $Stage -Recurse -File -Force |
        Where-Object { $_.Name -match $SensitivePattern }
)

if ($Suspicious.Count -gt 0) {

    $Suspicious | Select-Object FullName | Format-Table -AutoSize

    throw "Sensitive filename review required"
}

# 07. Export ZIP

$Zip = "$Stage.zip"

Compress-Archive -Path "$Stage\*" -DestinationPath $Zip -CompressionLevel Optimal

Add-Type -AssemblyName System.IO.Compression.FileSystem

# NOTE: the type literal must stay on ONE line.
$Archive = [System.IO.Compression.ZipFile]::OpenRead($Zip)

try {

    $ZipFileCount = @(
        $Archive.Entries |
            Where-Object { -not [string]::IsNullOrEmpty($_.Name) }
    ).Count

} finally {

    $Archive.Dispose()

}

# The inventory CSV is written after the inventory was taken, so the archive
# holds exactly one more file than the inventory lists.
$ExpectedArchiveFiles = $Inventory.Count + 1

if ($ZipFileCount -ne $ExpectedArchiveFiles) {
    throw "Archive file count mismatch: expected $ExpectedArchiveFiles, found $ZipFileCount"
}

$ZipItem = Get-Item -LiteralPath $Zip

$Summary = [PSCustomObject]@{

    module        = "M19_DOC_INPUT"
    source_files  = $Inventory.Count
    archive_files = $ZipFileCount
    archive_path  = $Zip
    archive_bytes = $ZipItem.Length
    archive_mib   = [math]::Round($ZipItem.Length / 1MB, 4)
    sha256        = (Get-FileHash -LiteralPath $Zip -Algorithm SHA256).Hash
    status        = "PASS"
}

$Summary | Format-List

$Summary |
    ConvertTo-Json -Depth 5 |
    Set-Content "$Release\M19_documentation_input.json" -Encoding UTF8

Write-Host "M19_DOCUMENTATION_INPUT_PASS" -ForegroundColor Green