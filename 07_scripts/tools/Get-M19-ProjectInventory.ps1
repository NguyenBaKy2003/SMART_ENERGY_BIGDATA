$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path `
    $Root "06_tests\evidence\M19"

New-Item `
    -ItemType Directory `
    -Path $Evidence `
    -Force | Out-Null

$Started = Get-Date

# ==================================================
# 01. Project directory inventory
# ==================================================

$SourceFolders = @(
    "01_docs",
    "02_config",
    "03_src",
    "05_dashboard",
    "06_tests",
    "07_scripts",
    "09_infrastructure"
)

$AllowedExtensions = @(
    ".py",
    ".ps1",
    ".sh",
    ".yaml",
    ".yml",
    ".json",
    ".xml",
    ".sql",
    ".md",
    ".txt",
    ".toml",
    ".csv",
    ".css",
    ".html"
)

$Inventory = @(
    foreach ($Folder in $SourceFolders) {

        $Path = Join-Path $Root $Folder

        if (-not (Test-Path $Path)) {
            throw "Missing project directory: $Folder"
        }

        Get-ChildItem $Path -Recurse -File |
            Where-Object {

                $_.FullName -notmatch `
                    '\\(__pycache__|\.git|\.venv|node_modules|evidence|\.pytest_cache)\\' -and

                $_.Name -notmatch `
                    '(^\.env($|\.)|credential|secret|password|\.bak)' -and

                (
                    $_.Extension -in $AllowedExtensions -or
                    $_.Name -eq "Dockerfile"
                )

            } |
            ForEach-Object {

                $Relative = $_.FullName.Substring(
                    $Root.Length + 1
                )

                [PSCustomObject]@{
                    folder = $Folder

                    relative_path = (
                        $Relative.Replace("\", "/")
                    )

                    extension = $_.Extension

                    size_bytes = $_.Length

                    sha256 = (
                        Get-FileHash `
                            $_.FullName `
                            -Algorithm SHA256
                    ).Hash.ToLowerInvariant()
                }
            }
    }
)

if ($Inventory.Count -eq 0) {
    throw "Project inventory is empty"
}

$Inventory |
    Sort-Object relative_path |
    Export-Csv `
        "$Evidence\source_inventory.csv" `
        -NoTypeInformation `
        -Encoding UTF8

Write-Host "[PASS] Source inventory"


# ==================================================
# 02. Python source statistics
# ==================================================

$PythonFiles = @(
    $Inventory |
        Where-Object extension -eq ".py"
)

$PythonLines = 0

foreach ($File in $PythonFiles) {

    $Path = Join-Path `
        $Root $File.relative_path

    $PythonLines += @(
        Get-Content $Path
    ).Count
}

$SourceSummary = @(
    $Inventory |
        Group-Object folder |
        ForEach-Object {

            [PSCustomObject]@{
                folder = $_.Name

                files = $_.Count

                size_bytes = (
                    $_.Group |
                        Measure-Object size_bytes -Sum
                ).Sum
            }
        }
)

$SourceSummary |
    Format-Table -AutoSize

$SourceSummary |
    Export-Csv `
        "$Evidence\source_summary.csv" `
        -NoTypeInformation `
        -Encoding UTF8


# ==================================================
# 03. Python environment
# ==================================================

$Python = Join-Path `
    $Root ".venv\Scripts\python.exe"

if (-not (Test-Path $Python)) {
    throw "Python environment missing"
}

$PythonVersion = & $Python --version

if ($LASTEXITCODE -ne 0) {
    throw "Python version check failed"
}

$Dependencies = & $Python -m pip list --format=freeze

if ($LASTEXITCODE -ne 0) {
    throw "Dependency inventory failed"
}

$Dependencies |
    Set-Content `
        "$Evidence\installed_dependencies.txt" `
        -Encoding UTF8

Write-Host "[PASS] Python environment inventory"


# ==================================================
# 04. Git inventory - read only
# ==================================================

Push-Location $Root

try {

    git rev-parse --is-inside-work-tree

    if ($LASTEXITCODE -ne 0) {
        throw "Git repository not initialized"
    }

    $GitBranch = git branch --show-current

    $GitCommit = git rev-parse HEAD

    $GitCommitValid = ($LASTEXITCODE -eq 0)

    if (-not $GitCommitValid) {
        $GitCommit = $null
    }

    $GitStatus = @(
        git status --porcelain
    )

    $GitTags = @(
        git tag --list
    )

    $GitStatus |
        Set-Content `
            "$Evidence\git_status.txt" `
            -Encoding UTF8

    if ($GitCommitValid) {

        git log -10 `
            --pretty=format:"%h | %ad | %s" `
            --date=iso |
            Set-Content `
                "$Evidence\git_recent_commits.txt" `
                -Encoding UTF8
    }

} finally {

    Pop-Location

}

Write-Host "[PASS] Git inventory"


# ==================================================
# 05. Acceptance manifest inventory
# ==================================================

$RequiredModules = @(
    "M15",
    "M16",
    "M17",
    "M18"
)

$Acceptance = @(
    foreach ($Module in $RequiredModules) {

        $Relative = (
            "06_tests/evidence/" +
            "$Module/" +
            "${Module}_final_acceptance.json"
        )

        $Path = Join-Path $Root $Relative

        if (-not (Test-Path $Path)) {
            throw "Missing acceptance: $Module"
        }

        $Manifest = Get-Content $Path -Raw |
            ConvertFrom-Json

        if ($Manifest.status -ne "PASS") {
            throw "Module not accepted: $Module"
        }

        [PSCustomObject]@{
            module = $Module

            relative_path = $Relative

            sha256 = (
                Get-FileHash `
                    $Path `
                    -Algorithm SHA256
            ).Hash.ToLowerInvariant()

            checked_at_utc = (
                $Manifest.checked_at_utc
            )

            status = $Manifest.status
        }
    }
)

$Acceptance |
    Export-Csv `
        "$Evidence\module_acceptance_inventory.csv" `
        -NoTypeInformation `
        -Encoding UTF8

$Acceptance |
    Select-Object module, checked_at_utc, status |
    Format-Table -AutoSize


# ==================================================
# 06. Performance chart inventory
# ==================================================

$Charts = @(
    foreach ($Module in @("M17", "M18")) {

        $ChartRoot = Join-Path `
            $Root "06_tests\evidence\$Module\charts"

        if (-not (Test-Path $ChartRoot)) {
            throw "Chart directory missing: $Module"
        }

        Get-ChildItem `
            $ChartRoot `
            -File `
            -Filter "*.html" |
            ForEach-Object {

                [PSCustomObject]@{
                    module = $Module

                    file = $_.Name

                    relative_path = (
                        $_.FullName.Substring(
                            $Root.Length + 1
                        ).Replace("\", "/")
                    )

                    size_bytes = $_.Length
                }
            }
    }
)

$BatchChartCount = @(
    $Charts |
        Where-Object module -eq "M17"
).Count

$StreamChartCount = @(
    $Charts |
        Where-Object module -eq "M18"
).Count

if (
    $BatchChartCount -ne 6 -or
    $StreamChartCount -ne 7
) {
    throw "Unexpected performance chart inventory"
}

$Charts |
    Export-Csv `
        "$Evidence\chart_inventory.csv" `
        -NoTypeInformation `
        -Encoding UTF8

Write-Host "[PASS] Performance charts: 13/13"


# ==================================================
# 07. Root file inventory
# ==================================================

$RootFiles = @(
    Get-ChildItem $Root -File -Force |
        Select-Object Name, Length
)

$RootFiles |
    Export-Csv `
        "$Evidence\root_files.csv" `
        -NoTypeInformation `
        -Encoding UTF8


# ==================================================
# 08. Project inventory manifest
# ==================================================

$Summary = [PSCustomObject]@{

    project = "SMART_ENERGY_BIGDATA"

    module = "M19.01"

    target_release = "1.1.0"

    project_root = $Root

    source_files = $Inventory.Count

    python_files = $PythonFiles.Count

    python_physical_lines = $PythonLines

    source_bytes = (
        $Inventory |
            Measure-Object size_bytes -Sum
    ).Sum

    python_version = $PythonVersion

    installed_dependencies = $Dependencies.Count

    git_branch = $GitBranch

    git_commit = $GitCommit

    git_has_commit = $GitCommitValid

    git_clean = ($GitStatus.Count -eq 0)

    git_pending_changes = $GitStatus.Count

    git_tags = @($GitTags)

    acceptance_manifests = $Acceptance.Count

    batch_charts = $BatchChartCount

    streaming_charts = $StreamChartCount

    total_performance_charts = $Charts.Count

    source_summary = $SourceSummary

    upstream_acceptance = $Acceptance

    limitations = @(
        "Inventory does not execute all source files",
        "Filename filtering is not a secret scanner",
        "Git clean status is informational",
        "Release packaging is pending"
    )

    duration_seconds = [math]::Round(
        ((Get-Date) - $Started).TotalSeconds,
        3
    )

    checked_at_utc = (
        (Get-Date).ToUniversalTime().ToString("o")
    )

    status = "PASS"
}

$Summary |
    ConvertTo-Json -Depth 20 |
    Set-Content `
        "$Evidence\project_inventory.json" `
        -Encoding UTF8

$Summary |
    Select-Object `
        project,
        module,
        target_release,
        source_files,
        python_files,
        python_physical_lines,
        installed_dependencies,
        git_branch,
        git_has_commit,
        git_clean,
        git_pending_changes,
        acceptance_manifests,
        total_performance_charts,
        duration_seconds,
        status |
    Format-List

Write-Host "M19_01_PROJECT_INVENTORY_PASS" `
    -ForegroundColor Green