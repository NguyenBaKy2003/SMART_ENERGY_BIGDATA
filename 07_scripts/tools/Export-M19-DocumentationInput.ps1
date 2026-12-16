$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Release = Join-Path $Root "10_release"

$Stamp = Get-Date -Format "yyyyMMdd_HHmmss"

$Stage = Join-Path `
    $Release "M19_DOC_INPUT_$Stamp"

New-Item -ItemType Directory `
    -Path $Stage -Force | Out-Null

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

    if (-not (Test-Path $Source)) {
        continue
    }

    $Target = Join-Path $Stage $Folder

    robocopy `
        $Source $Target `
        /E /R:1 /W:1 `
        /XD __pycache__ .pytest_cache .venv delivery `
        /XF *.pyc *.pyo *.bak* *.zip *.env .env .env.* `
        /NFL /NDL /NJH /NJS

    if ($LASTEXITCODE -ge 8) {
        throw "Copy failed: $Folder"
    }

    Write-Host "[PASS] $Folder"
}

# 02. Acceptance evidence and benchmark metrics

foreach ($Module in @(
    "M13",
    "M14",
    "M15",
    "M16",
    "M17",
    "M18",
    "M19"
)) {

    $Source = Join-Path `
        $Root "06_tests\evidence\$Module"

    if (-not (Test-Path $Source)) {
        continue
    }

    $Target = Join-Path `
        $Stage "06_tests\evidence\$Module"

    New-Item -ItemType Directory `
        -Path $Target -Force | Out-Null

    Get-ChildItem $Source -File |
        Where-Object {
            $_.Extension -in @(
                ".json",
                ".csv",
                ".txt",
                ".md"
            )
        } |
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

    if (Test-Path $Source -PathType Leaf) {

        Copy-Item $Source $Stage

    }
}

# 04. Git information

Push-Location $Root

try {

    git log --oneline --all |
        Set-Content `
            "$Stage\git_history.txt" `
            -Encoding UTF8

    git status --short |
        Set-Content `
            "$Stage\git_status.txt" `
            -Encoding UTF8

    git tag --list |
        Set-Content `
            "$Stage\git_tags.txt" `
            -Encoding UTF8

} finally {
    Pop-Location
}

# 05. Source inventory for verification

$Inventory = @(
    Get-ChildItem $Stage -Recurse -File -Force |
        ForEach-Object {

            [PSCustomObject]@{

                relative_path = (
                    $_.FullName.Substring(
                        $Stage.Length + 1
                    ).Replace("\", "/")
                )

                size_bytes = $_.Length

                sha256 = (
                    Get-FileHash `
                        $_.FullName `
                        -Algorithm SHA256
                ).Hash.ToLowerInvariant()
            }
        }
)

$Inventory |
    Export-Csv `
        "$Stage\documentation_input_inventory.csv" `
        -NoTypeInformation `
        -Encoding UTF8

# 06. Check filenames before packaging

$Suspicious = @(
    Get-ChildItem $Stage -Recurse -File -Force |
        Where-Object {

            $_.Name -match `
                '(^\.env($|\.)|credential|secret|private.key|\.pem$|\.pfx$)'

        }
)

if ($Suspicious.Count -gt 0) {

    $Suspicious |
        Select-Object FullName |
        Format-Table -AutoSize

    throw "Sensitive filename review required"
}

# 07. Export ZIP

$Zip = "$Stage.zip"

Compress-Archive `
    -Path "$Stage\*" `
    -DestinationPath $Zip `
    -CompressionLevel Optimal

Add-Type -AssemblyName `
    System.IO.Compression.FileSystem

$Archive = [
    System.IO.Compression.ZipFile
]::OpenRead($Zip)

try {

    $ZipFileCount = @(
        $Archive.Entries |
            Where-Object {
                -not [string]::IsNullOrEmpty($_.Name)
            }
    ).Count

} finally {

    $Archive.Dispose()

}

$Summary = [PSCustomObject]@{

    module = "M19_DOC_INPUT"

    source_files = $Inventory.Count

    archive_files = $ZipFileCount

    archive_path = $Zip

    archive_bytes = (Get-Item $Zip).Length

    archive_mib = [math]::Round(
        (Get-Item $Zip).Length / 1MB,
        4
    )

    sha256 = (
        Get-FileHash $Zip -Algorithm SHA256
    ).Hash

    status = "PASS"
}

$Summary | Format-List

$Summary |
    ConvertTo-Json -Depth 5 |
    Set-Content `
        "$Release\M19_documentation_input.json" `
        -Encoding UTF8

Write-Host "M19_DOCUMENTATION_INPUT_PASS" `
    -ForegroundColor Green