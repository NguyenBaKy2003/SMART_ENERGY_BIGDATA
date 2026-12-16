$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path $Root "06_tests\evidence\M16"

New-Item `
    -ItemType Directory `
    -Path $Evidence `
    -Force | Out-Null

# ==================================================
# 01. Existing reproducibility datasets
# ==================================================

$A = Join-Path $Root `
    "04_data\_generator_tests\20261216_030620_A"

$B = Join-Path $Root `
    "04_data\_generator_tests\20261216_030620_B"

foreach ($Folder in @($A, $B)) {

    if (-not (Test-Path $Folder -PathType Container)) {

        throw "Reproducibility dataset missing: $Folder"

    }

}

$ManifestA = Get-Content `
    (Join-Path $A "manifest.json") `
    -Raw | ConvertFrom-Json

$ManifestB = Get-Content `
    (Join-Path $B "manifest.json") `
    -Raw | ConvertFrom-Json

# ==================================================
# 02. Validate generation configuration
# ==================================================

foreach ($M in @($ManifestA, $ManifestB)) {

    if (
        $M.status -ne "PASS" -or
        $M.generator_version -ne "2.0.0" -or
        $M.profile -ne "DEV" -or
        $M.random_seed -ne 42 -or
        $M.meters -ne 20 -or
        $M.days -ne 7 -or
        $M.interval_minutes -ne 30 -or
        $M.batch_size -ne 5000 -or
        $M.raw_rows -ne 6720 -or
        $M.expected_unique_readings -ne 6653 -or
        $M.ground_truth_rows -ne 336
    ) {

        throw "Invalid reproducibility configuration"

    }

}

if (
    -not $ManifestA.run_id -or
    -not $ManifestB.run_id -or
    $ManifestA.run_id -eq $ManifestB.run_id
) {

    throw "Expected two independent generation runs"

}

# Compare identical settings, excluding output path.

$SettingsA = $ManifestA.settings |
    Select-Object * -ExcludeProperty output |
    ConvertTo-Json -Depth 20 -Compress

$SettingsB = $ManifestB.settings |
    Select-Object * -ExcludeProperty output |
    ConvertTo-Json -Depth 20 -Compress

if ($SettingsA -ne $SettingsB) {

    throw "Generator settings mismatch"

}

Write-Host "[PASS] Independent generation runs"
Write-Host "[PASS] Identical generator configuration"

# ==================================================
# 03. Compare SHA256 and manifest integrity
# ==================================================

$Files = @(
    "raw/reading.parquet",
    "reference/meter.csv",
    "reference/tariff.csv",
    "ground_truth/anomaly.parquet"
)

$Results = foreach ($File in $Files) {

    $FileA = Join-Path $A $File
    $FileB = Join-Path $B $File

    if (
        -not (Test-Path $FileA -PathType Leaf) -or
        -not (Test-Path $FileB -PathType Leaf)
    ) {

        throw "Dataset file missing: $File"

    }

    $HashA = (
        Get-FileHash $FileA -Algorithm SHA256
    ).Hash.ToLowerInvariant()

    $HashB = (
        Get-FileHash $FileB -Algorithm SHA256
    ).Hash.ToLowerInvariant()

    $ExpectedA = @(
        $ManifestA.files |
            Where-Object relative_path -eq $File
    )

    $ExpectedB = @(
        $ManifestB.files |
            Where-Object relative_path -eq $File
    )

    $SizeA = (Get-Item $FileA).Length
    $SizeB = (Get-Item $FileB).Length

    $Match = (
        $ExpectedA.Count -eq 1 -and
        $ExpectedB.Count -eq 1 -and
        $HashA -eq $HashB -and
        $HashA -eq $ExpectedA[0].sha256 -and
        $HashB -eq $ExpectedB[0].sha256 -and
        $SizeA -eq $SizeB -and
        $SizeA -eq $ExpectedA[0].size_bytes -and
        $SizeB -eq $ExpectedB[0].size_bytes
    )

    [PSCustomObject]@{

        file = $File

        size_bytes = $SizeA

        sha256_a = $HashA

        sha256_b = $HashB

        hash_match = ($HashA -eq $HashB)

        manifest_match = $Match

        status = if ($Match) {
            "PASS"
        } else {
            "FAIL"
        }

    }

}

$Results |
    Select-Object `
        file,
        size_bytes,
        hash_match,
        manifest_match,
        status |
    Format-Table -AutoSize

# ==================================================
# 04. Calculate acceptance results
# ==================================================

$Passed = @(
    $Results |
        Where-Object status -eq "PASS"
).Count

$Failed = $Results.Count - $Passed

$Status = if (
    $Results.Count -eq 4 -and
    $Passed -eq 4 -and
    $Failed -eq 0
) {

    "PASS"

} else {

    "FAIL"

}

# ==================================================
# 05. Save official evidence
# ==================================================

$Summary = [PSCustomObject]@{

    module = "M16.02"

    test = "Generator Reproducibility"

    generator_version = "2.0.0"

    profile = "DEV"

    seed = 42

    source_a = $A

    source_b = $B

    run_id_a = $ManifestA.run_id

    run_id_b = $ManifestB.run_id

    configuration_match = $true

    independent_runs = $true

    raw_rows_per_run = 6720

    ground_truth_rows_per_run = 336

    executed_checks = $Results.Count

    passed = $Passed

    failed = $Failed

    checks = @($Results)

    checked_at_utc = (
        (Get-Date).ToUniversalTime().ToString("o")
    )

    status = $Status

}

$Output = Join-Path `
    $Evidence "reproducibility_manifest.json"

$Summary |
    ConvertTo-Json -Depth 15 |
    Set-Content $Output -Encoding UTF8

$Summary |
    Select-Object `
        module,
        generator_version,
        profile,
        seed,
        configuration_match,
        independent_runs,
        executed_checks,
        passed,
        failed,
        status |
    Format-List

Write-Host "Evidence: $Output"

if ($Status -ne "PASS") {

    throw "Reproducibility acceptance failed"

}

Write-Host `
    "M16_REPRODUCIBILITY_EVIDENCE_PASS" `
    -ForegroundColor Green