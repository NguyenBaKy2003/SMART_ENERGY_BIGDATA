$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path `
    $Root "06_tests\evidence\M16"

function Read-AcceptedManifest {

    param([string]$Name)

    $Path = Join-Path $Evidence $Name

    if (-not (Test-Path $Path -PathType Leaf)) {
        throw "Missing evidence: $Name"
    }

    $Data = Get-Content $Path -Raw |
        ConvertFrom-Json

    if ($Data.status -ne "PASS") {
        throw "Evidence not accepted: $Name"
    }

    Write-Host "[PASS] $Name" `
        -ForegroundColor Green

    return $Data
}

# ==================================================
# 01. Load accepted evidence
# ==================================================

$Validation = Read-AcceptedManifest `
    "generator_validation_summary.json"

$Migration = Read-AcceptedManifest `
    "benchmark_migration_manifest.json"

$Health = Read-AcceptedManifest `
    "benchmark_hdfs_health.json"

$Repro = Read-AcceptedManifest `
    "reproducibility_manifest.json"

# ==================================================
# 02. Validate acceptance results
# ==================================================

if (
    $Validation.executed_profiles -ne 3 -or
    $Validation.passed_profiles -ne 3 -or
    $Validation.executed_checks -ne 102 -or
    $Validation.passed_checks -ne 102 -or
    $Validation.failed_checks -ne 0
) {
    throw "Dataset validation incomplete"
}

if (
    $Migration.verified_files -ne 15 -or
    $Health.total_files -ne 15 -or
    $Health.total_bytes -ne $Migration.total_bytes -or
    -not $Health.healthy -or
    -not $Health.zero_missing_blocks -or
    -not $Health.zero_corrupt_blocks -or
    -not $Health.zero_under_replicated
) {
    throw "HDFS migration acceptance incomplete"
}

if (
    $Repro.passed -ne 4 -or
    $Repro.failed -ne 0
) {
    throw "Reproducibility acceptance incomplete"
}

# ==================================================
# 03. Validate expected profiles
# ==================================================

$Expected = @{
    SMALL = 576000
    MEDIUM = 2880000
    LARGE = 5760000
}

$Profiles = @($Validation.profiles)

$UniqueProfiles = @(
    $Profiles |
        Select-Object -ExpandProperty profile -Unique
)

if ($UniqueProfiles.Count -ne 3) {
    throw "Invalid profile inventory"
}

foreach ($P in $Profiles) {

    if (
        -not $Expected.ContainsKey($P.profile) -or
        $P.generator_version -ne "2.0.0" -or
        $P.random_seed -ne 42 -or
        $P.status -ne "PASS" -or
        $P.passed -ne 34 -or
        $P.failed -ne 0 -or
        $P.raw_rows -ne $Expected[$P.profile] -or
        $P.unique_rows -ne (
            $Expected[$P.profile] * 0.99
        ) -or
        $P.ground_truth_rows -ne (
            $Expected[$P.profile] * 0.05
        )
    ) {
        throw "Invalid profile: $($P.profile)"
    }

    # Reconcile validated file hashes with migration.

    foreach ($Source in $P.source_files) {

        $MatchesFound = @(
            $Migration.files |
                Where-Object {
                    $_.profile -eq $P.profile -and
                    $_.relative_path -eq $Source.relative_path
                }
        )

        if (
            $MatchesFound.Count -ne 1 -or
            $MatchesFound[0].status -ne "PASS" -or
            -not $MatchesFound[0].checksum_match -or
            $MatchesFound[0].sha256 -ne $Source.sha256
        ) {
            throw (
                "Migration lineage mismatch: " +
                $P.profile + "/" +
                $Source.relative_path
            )
        }
    }

    Write-Host "[PASS] $($P.profile) dataset lineage" `
        -ForegroundColor Green
}

# ==================================================
# 04. Calculate dataset totals
# ==================================================

$TotalRaw = (
    $Profiles |
        Measure-Object raw_rows -Sum
).Sum

$TotalUnique = (
    $Profiles |
        Measure-Object unique_rows -Sum
).Sum

$TotalTruth = (
    $Profiles |
        Measure-Object ground_truth_rows -Sum
).Sum

$TotalRawBytes = (
    $Profiles |
        Measure-Object raw_size_bytes -Sum
).Sum

if (
    $TotalRaw -ne 9216000 -or
    $TotalUnique -ne 9123840 -or
    $TotalTruth -ne 460800
) {
    throw "Dataset scale reconciliation failed"
}

# ==================================================
# 05. Export benchmark dataset inventory
# ==================================================

$Profiles |
    Select-Object `
        profile,
        generator_version,
        random_seed,
        meters,
        raw_rows,
        unique_rows,
        duplicate_rows,
        missing_rows,
        ground_truth_rows,
        raw_size_bytes,
        raw_size_mib,
        parquet_files,
        parquet_row_groups,
        spark_input_partitions,
        generation_seconds,
        status |
    Export-Csv `
        "$Evidence\benchmark_dataset_inventory.csv" `
        -NoTypeInformation `
        -Encoding UTF8

# ==================================================
# 06. Final acceptance
# ==================================================

$Summary = [PSCustomObject]@{

    project = "SMART_ENERGY_BIGDATA"

    module = "M16"

    generator_version = "2.0.0"

    benchmark_storage = "HDFS"

    benchmark_hdfs_root = $Migration.hdfs_root

    profiles = 3

    total_raw_rows = [long]$TotalRaw

    total_unique_rows = [long]$TotalUnique

    total_ground_truth_rows = [long]$TotalTruth

    total_raw_bytes = [long]$TotalRawBytes

    total_raw_mib = [math]::Round(
        $TotalRawBytes / 1MB, 4
    )

    total_hdfs_files = $Health.total_files

    total_hdfs_bytes = $Health.total_bytes

    total_hdfs_mib = $Health.total_mib

    validation_checks = $Validation.passed_checks

    validation_failed = 0

    reproducibility_checks = $Repro.passed

    checksum_verified_files = $Migration.verified_files

    hdfs_health = "HEALTHY"

    dataset_profiles = @($Profiles)

    production_data_preserved = "Separate benchmark paths"

    validation_scope = @(
        "Reading and ground truth schema",
        "Data volume and reference integrity",
        "Missing duplicate and late reconciliation",
        "Reset and spike label integrity",
        "SHA256 and HDFS readback"
    )

    limitations = @(
        "Reproducibility tested on DEV with identical settings",
        "Reset and spike detector performance not retested on S/M/L",
        "Single-node HDFS and Spark local execution",
        "Controlled performance benchmark pending M17"
    )

    checked_at_utc = (
        (Get-Date).ToUniversalTime().ToString("o")
    )

    status = "PASS"
}

$Summary |
    ConvertTo-Json -Depth 30 |
    Set-Content `
        "$Evidence\M16_final_acceptance.json" `
        -Encoding UTF8

$Summary |
    Select-Object `
        module,
        generator_version,
        profiles,
        total_raw_rows,
        total_unique_rows,
        total_ground_truth_rows,
        total_hdfs_files,
        total_hdfs_mib,
        validation_checks,
        reproducibility_checks,
        checksum_verified_files,
        hdfs_health,
        status |
    Format-List

Write-Host "M16_07_FINAL_ACCEPTANCE_PASS" `
    -ForegroundColor Green

Write-Host "M16_GENERATOR_DATA_SCALE_PASS" `
    -ForegroundColor Green