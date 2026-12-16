$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path `
    $Root "06_tests\evidence\M17"

function Read-AcceptedManifest {

    param([string]$Path)

    if (-not (Test-Path $Path -PathType Leaf)) {

        throw "Missing manifest: $Path"

    }

    $Data = Get-Content $Path -Raw |
        ConvertFrom-Json

    if ($Data.status -ne "PASS") {

        throw "Manifest not accepted: $Path"

    }

    Write-Host "[PASS] $(Split-Path $Path -Leaf)" `
        -ForegroundColor Green

    return $Data
}


# ==================================================
# 01. UPSTREAM EVIDENCE
# ==================================================

$M15 = Read-AcceptedManifest (
    Join-Path $Root `
        "06_tests\evidence\M15\M15_final_acceptance.json"
)

$M16 = Read-AcceptedManifest (
    Join-Path $Root `
        "06_tests\evidence\M16\M16_final_acceptance.json"
)

$Machine = Read-AcceptedManifest (
    Join-Path $Evidence "machine_environment.json"
)

$Benchmark = Read-AcceptedManifest (
    Join-Path $Evidence "batch_benchmark_ALL.json"
)

$Reconciliation = Read-AcceptedManifest (
    Join-Path $Evidence "result_reconciliation.json"
)

$Analysis = Read-AcceptedManifest (
    Join-Path $Evidence "performance_analysis.json"
)


# ==================================================
# 02. BENCHMARK ACCEPTANCE
# ==================================================

if (
    $Benchmark.storage -ne "HDFS" -or
    $Benchmark.generator_version -ne "2.0.0" -or
    $Benchmark.scope -ne "ALL" -or
    $Benchmark.measured_runs -ne 18 -or
    $Benchmark.warmup_runs -ne 6 -or
    -not $Benchmark.result_equality
) {

    throw "Benchmark acceptance failed"

}

if (
    $Benchmark.run_id -ne $Reconciliation.run_id -or
    $Benchmark.run_id -ne $Analysis.run_id -or
    $Reconciliation.passed -ne 24 -or
    $Reconciliation.failed -ne 0 -or
    $Analysis.reconciled_runs -ne 24 -or
    $Analysis.generated_charts -ne 6
) {

    throw "Evidence lineage mismatch"

}

if (
    $Benchmark.hdfs_root -ne
    $M16.benchmark_hdfs_root
) {

    throw "M16 benchmark source mismatch"

}

Write-Host "[PASS] Benchmark lineage"
Write-Host "[PASS] 18 measured runs"
Write-Host "[PASS] 6 warm-up runs"
Write-Host "[PASS] 24 independently reconciled runs"


# ==================================================
# 03. CONFIGURATION ACCEPTANCE
# ==================================================

$Config = $Benchmark.spark_configuration

if (
    $Config.'spark.master' -ne "local[4]" -or
    $Config.'spark.driver.memory' -ne "2g" -or
    $Config.'spark.sql.shuffle.partitions' -ne "16" -or
    $Config.'spark.sql.adaptive.enabled' -ne "false" -or
    $Config.'spark.sql.autoBroadcastJoinThreshold' -ne "-1" -or
    $Config.'spark.sql.join.preferSortMergeJoin' -ne "true" -or
    $Config.'spark.sql.session.timeZone' -ne "UTC"
) {

    throw "Controlled experiment configuration mismatch"

}

Write-Host "[PASS] Controlled Spark configuration"


# ==================================================
# 04. PERFORMANCE ACCEPTANCE
# ==================================================

$Profiles = @($Analysis.performance)

$ExpectedRows = @{
    SMALL = 576000
    MEDIUM = 2880000
    LARGE = 5760000
}

if (
    $Profiles.Count -ne 3 -or
    @(
        $Profiles |
            Select-Object -ExpandProperty profile -Unique
    ).Count -ne 3
) {

    throw "Expected three unique profile summaries"

}

foreach ($P in $Profiles) {

    if (
        -not $ExpectedRows.ContainsKey($P.profile) -or
        $P.status -ne "PASS" -or
        -not $P.result_equal -or
        $P.input_rows -ne $ExpectedRows[$P.profile] -or
        $P.baseline_median_seconds -le 0 -or
        $P.optimized_median_seconds -le 0
    ) {

        throw "Invalid performance profile: $($P.profile)"

    }

    $Speedup = (
        $P.baseline_median_seconds /
        $P.optimized_median_seconds
    )

    if (
        [math]::Abs(
            $Speedup - $P.speedup
        ) -gt 0.0001
    ) {

        throw "Invalid speedup: $($P.profile)"

    }

    Write-Host (
        "[PASS] {0}: Speedup={1:N4}x" -f
        $P.profile,
        $P.speedup
    )

}


# ==================================================
# 05. CHART INVENTORY
# ==================================================

$Charts = @($Analysis.charts)

if (
    $Charts.Count -ne 6 -or
    @(
        $Charts |
            Select-Object -ExpandProperty file -Unique
    ).Count -ne 6
) {

    throw "Invalid chart inventory"

}

foreach ($Chart in $Charts) {

    $Path = Join-Path `
        "$Evidence\charts" `
        $Chart.file

    if (
        -not (Test-Path $Path -PathType Leaf) -or
        (Get-Item $Path).Length -ne $Chart.size_bytes
    ) {

        throw "Chart evidence invalid: $Path"

    }

    Write-Host "[PASS] Chart: $($Chart.file)"

}


# ==================================================
# 06. FINAL ACCEPTANCE MANIFEST
# ==================================================

$Summary = [PSCustomObject]@{

    project = "SMART_ENERGY_BIGDATA"

    module = "M17"

    benchmark_name = "Controlled Spark Join Benchmark"

    run_id = $Benchmark.run_id

    storage = "HDFS"

    generator_version = "2.0.0"

    profiles = 3

    measured_runs = 18

    warmup_runs = 6

    reconciled_runs = 24

    baseline_strategy = "SortMergeJoin"

    optimized_strategy = "BroadcastHashJoin"

    spark_configuration = $Config

    machine_environment = $Machine

    initialization_seconds = (
        $Benchmark.initialization_seconds
    )

    benchmark_duration_seconds = (
        $Benchmark.duration_seconds
    )

    result_equality = $true

    generated_charts = 6

    improved_profiles = @(
        $Profiles |
            Where-Object speedup -gt 1
    ).Count

    performance = $Profiles

    limitations = $Analysis.limitations

    checked_at_utc = (
        (Get-Date).ToUniversalTime().ToString("o")
    )

    status = "PASS"

}

$Summary |
    ConvertTo-Json -Depth 30 |
    Set-Content `
        "$Evidence\M17_final_acceptance.json" `
        -Encoding UTF8

$Summary |
    Select-Object `
        module,
        run_id,
        storage,
        profiles,
        measured_runs,
        warmup_runs,
        reconciled_runs,
        result_equality,
        improved_profiles,
        generated_charts,
        benchmark_duration_seconds,
        status |
    Format-List

$Profiles |
    Select-Object `
        profile,
        input_rows,
        baseline_median_seconds,
        optimized_median_seconds,
        speedup,
        runtime_reduction_pct,
        status |
    Format-Table -AutoSize

Write-Host "M17_07_FINAL_ACCEPTANCE_PASS" `
    -ForegroundColor Green

Write-Host "M17_CONTROLLED_BATCH_BENCHMARK_PASS" `
    -ForegroundColor Green