$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path `
    $Root "06_tests\evidence\M15"

function Read-Manifest {

    param([string]$Name)

    $Path = Join-Path $Evidence $Name

    if (-not (Test-Path $Path -PathType Leaf)) {
        throw "Missing manifest: $Name"
    }

    $Manifest = Get-Content `
        $Path -Raw | ConvertFrom-Json

    if ($Manifest.status -ne "PASS") {
        throw "Manifest not accepted: $Name"
    }

    return $Manifest
}

# 01. Validate upstream evidence.

$UpstreamFiles = @(
    "storage_manifest.json",
    "bronze_hdfs_LARGE.json",
    "quality_hdfs_LARGE.json",
    "consumption_hdfs_LARGE.json",
    "aggregation_hdfs_LARGE.json",
    "cost_hdfs_LARGE.json",
    "anomaly_hdfs_LARGE.json",
    "serving_export_LARGE.json",
    "serving_integration_LARGE.json",
    "serving_metadata_LARGE.json",
    "dashboard_hdfs_manifest.json"
)

foreach ($Name in $UpstreamFiles) {

    $null = Read-Manifest $Name

    Write-Host "[PASS] $Name" `
        -ForegroundColor Green
}

# 02. Read reconciliation manifests.

$Gold = Read-Manifest `
    "full_reconciliation_gold_LARGE.json"

$Core = Read-Manifest `
    "full_reconciliation_core_LARGE.json"

$Timestamp = Read-Manifest `
    "timestamp_validation_LARGE.json"

$Health = Read-Manifest `
    "hdfs_health_manifest.json"

$Datasets = @($Core.datasets) + @($Gold.datasets)

if (
    $Gold.passed -ne 13 -or
    $Gold.failed -ne 0 -or
    $Core.passed -ne 7 -or
    $Core.failed -ne 0 -or
    $Datasets.Count -ne 20
) {
    throw "Invalid reconciliation inventory"
}

# 03. Validate timestamp and health evidence.

if (
    $Timestamp.passed -ne 7 -or
    $Timestamp.failed -ne 0
) {
    throw "Timestamp acceptance incomplete"
}

if (
    -not $Health.healthy -or
    -not $Health.zero_under_replicated -or
    -not $Health.zero_missing_blocks -or
    -not $Health.zero_corrupt_blocks
) {
    throw "HDFS is not healthy"
}

# 04. Validate all dataset results.

foreach ($Dataset in $Datasets) {

    if (
        $Dataset.status -ne "PASS" -or
        $null -eq $Dataset.mismatched_rows -or
        $Dataset.mismatched_rows -ne 0 -or
        $Dataset.local_rows -ne $Dataset.hdfs_rows
    ) {

        throw (
            "Dataset reconciliation failed: " +
            $Dataset.layer + "/" +
            $Dataset.dataset
        )

    }

}

$UniqueDatasets = @(
    $Datasets |
        ForEach-Object {
            "$($_.layer)/$($_.dataset)"
        } |
        Sort-Object -Unique
)

if ($UniqueDatasets.Count -ne 20) {
    throw "Duplicate dataset evidence"
}

# 05. Calculate totals.

$LocalRows = (
    $Datasets |
        Measure-Object local_rows -Sum
).Sum

$HdfsRows = (
    $Datasets |
        Measure-Object hdfs_rows -Sum
).Sum

$Mismatch = (
    $Datasets |
        Measure-Object mismatched_rows -Sum
).Sum

$Runtime = (
    $Datasets |
        Measure-Object duration_seconds -Sum
).Sum

if (
    $LocalRows -ne 34778000 -or
    $HdfsRows -ne 34778000 -or
    $Mismatch -ne 0
) {
    throw "Total dataset reconciliation failed"
}

# 06. Export detailed evidence.

$Datasets |
    Select-Object `
        layer,
        dataset,
        local_rows,
        hdfs_rows,
        mismatched_rows,
        duration_seconds,
        status |
    Export-Csv `
        "$Evidence\full_reconciliation_LARGE.csv" `
        -NoTypeInformation `
        -Encoding UTF8

# 07. Publish final reconciliation manifest.

$Summary = [PSCustomObject]@{

    module = "M15.13"

    profile = "LARGE"

    upstream_manifests = $UpstreamFiles.Count

    expected_datasets = 20

    passed_datasets = 20

    failed_datasets = 0

    gold_datasets = $Gold.passed

    core_datasets = $Core.passed

    local_rows = [long]$LocalRows

    hdfs_rows = [long]$HdfsRows

    combined_logical_rows = [long](
        $LocalRows + $HdfsRows
    )

    mismatched_rows = [long]$Mismatch

    dataset_runtime_seconds = [math]::Round(
        $Runtime, 3
    )

    timestamp_validation = $Timestamp.status

    hdfs_health = $Health.status

    maximum_zone_peak = (
        $Timestamp.maximum_zone_peak
    )

    checked_at_utc = (
        (Get-Date).ToUniversalTime().ToString("o")
    )

    status = "PASS"

}

$Summary |
    ConvertTo-Json -Depth 10 |
    Set-Content `
        "$Evidence\full_reconciliation_summary.json" `
        -Encoding UTF8

$Summary | Format-List

Write-Host `
    "M15_13_FULL_DATA_RECONCILIATION_PASS" `
    -ForegroundColor Green