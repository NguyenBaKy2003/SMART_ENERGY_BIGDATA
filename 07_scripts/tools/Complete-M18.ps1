$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path `
    $Root "06_tests\evidence\M18"

$Started = Get-Date

$Checks = New-Object `
    System.Collections.Generic.List[object]


# ==================================================
# 01. Acceptance utilities
# ==================================================

function Assert-Check {

    param(
        [string]$Name,
        [bool]$Condition,
        [string]$Detail = ""
    )

    $Status = if ($Condition) {
        "PASS"
    } else {
        "FAIL"
    }

    $Checks.Add(
        [PSCustomObject]@{
            check = $Name
            detail = $Detail
            status = $Status
        }
    )

    if (-not $Condition) {

        Write-Host "[FAIL] $Name : $Detail" `
            -ForegroundColor Red

        throw "Acceptance failed: $Name"
    }

    Write-Host "[PASS] $Name" `
        -ForegroundColor Green
}


function Read-AcceptedManifest {

    param([string]$Path)

    Assert-Check `
        -Name "FILE_EXISTS_$(Split-Path $Path -Leaf)" `
        -Condition (
            Test-Path $Path -PathType Leaf
        )

    $Data = Get-Content $Path -Raw |
        ConvertFrom-Json

    Assert-Check `
        -Name "MANIFEST_PASS_$(Split-Path $Path -Leaf)" `
        -Condition (
            $Data.status -eq "PASS"
        )

    return $Data
}


# ==================================================
# 02. Upstream modules
# ==================================================

$M15 = Read-AcceptedManifest (
    Join-Path $Root `
        "06_tests\evidence\M15\M15_final_acceptance.json"
)

$M16 = Read-AcceptedManifest (
    Join-Path $Root `
        "06_tests\evidence\M16\M16_final_acceptance.json"
)

$M17 = Read-AcceptedManifest (
    Join-Path $Root `
        "06_tests\evidence\M17\M17_final_acceptance.json"
)

$Benchmark = Read-AcceptedManifest (
    Join-Path $Evidence `
        "streaming_benchmark_ALL.json"
)

$Reliability = Read-AcceptedManifest (
    Join-Path $Evidence `
        "streaming_reliability.json"
)

$Analysis = Read-AcceptedManifest (
    Join-Path $Evidence `
        "streaming_performance_analysis.json"
)


# ==================================================
# 03. Evidence lineage
# ==================================================

Assert-Check "BENCHMARK_RUN_LINEAGE" (
    $Benchmark.run_id -eq
    $Analysis.benchmark_run_id
)

Assert-Check "RELIABILITY_RUN_LINEAGE" (
    $Reliability.run_id -eq
    $Analysis.reliability_run_id
)

Assert-Check "BENCHMARK_SCOPE" (
    $Benchmark.scope -eq "ALL"
)

Assert-Check "HDFS_SOURCE_LINEAGE" (
    $Benchmark.source_storage -eq "HDFS" -and
    $Benchmark.source_path -eq (
        $M16.benchmark_hdfs_root +
        "/LARGE/raw/reading.parquet"
    )
)

Assert-Check "STREAMING_STORAGE" (
    $Benchmark.streaming_storage -eq "LOCAL"
)

Assert-Check "IDENTICAL_REPLAY_INPUT" (
    $Benchmark.identical_replay_input -eq $true
)

Assert-Check "IDENTICAL_OUTPUT_IDS" (
    $Benchmark.identical_output_event_ids -eq $true
)


# ==================================================
# 04. Streaming scenarios
# ==================================================

$Scenarios = @($Benchmark.scenarios)

Assert-Check "SCENARIO_COUNT" (
    $Scenarios.Count -eq 2
)

$Rates = @(
    $Scenarios |
        Select-Object -ExpandProperty target_rate |
        Sort-Object
)

Assert-Check "EXPECTED_RATES" (
    ($Rates -join ",") -eq "100,1000"
)

Assert-Check "INPUT_SHA256_MATCH" (
    @(
        $Scenarios |
            Select-Object `
                -ExpandProperty input_sha256 `
                -Unique
    ).Count -eq 1
)

Assert-Check "OUTPUT_SHA256_MATCH" (
    @(
        $Scenarios |
            Select-Object `
                -ExpandProperty output_event_ids_sha256 `
                -Unique
    ).Count -eq 1
)


foreach ($S in $Scenarios) {

    $Rate = [int]$S.target_rate

    $Prefix = "RATE_$Rate"

    Assert-Check "${Prefix}_STATUS" (
        $S.status -eq "PASS"
    )

    Assert-Check "${Prefix}_VALIDATION" (
        $S.executed_checks -eq 8 -and
        $S.passed_checks -eq 8
    )

    Assert-Check "${Prefix}_PUBLISHED_COUNT" (
        $S.input_events -eq 12000 -and
        $S.published_events -eq 12000 -and
        $S.consumed_input_rows -eq 12000
    )

    Assert-Check "${Prefix}_FILE_COUNT" (
        $S.published_files -eq (
            12000 / $Rate
        )
    )

    Assert-Check "${Prefix}_SINK_RECONCILIATION" (
        $S.expected_unique_events -eq
        $S.processed_unique_events -and
        $S.processed_unique_events -eq 11894
    )

    Assert-Check "${Prefix}_DUPLICATE_RECONCILIATION" (
        $S.expected_duplicate_rows -eq 106 -and
        $S.duplicate_sink_rows -eq 0 -and
        (
            $S.processed_unique_events +
            $S.expected_duplicate_rows
        ) -eq $S.published_events
    )

    Assert-Check "${Prefix}_NO_UNEXPECTED_LOSS" (
        $S.missing_event_ids -eq 0 -and
        $S.unexpected_event_ids -eq 0 -and
        $S.watermark_dropped_rows -eq 0
    )

    Assert-Check "${Prefix}_SOURCE_LATE_EVENTS" (
        $S.source_late_events -eq 183
    )

    $RateError = [math]::Abs(
        $S.actual_replay_rate - $Rate
    ) / $Rate

    Assert-Check "${Prefix}_REPLAY_RATE_TOLERANCE" (
        $RateError -le 0.01
    )

    Assert-Check "${Prefix}_BACKLOG_DRAINED" (
        $S.final_observed_backlog -eq 0 -and
        $S.max_observed_backlog -ge 0 -and
        $S.max_observed_backlog -le 12000
    )

    Assert-Check "${Prefix}_LATENCY_SAMPLES" (
        $S.latency_samples -eq
        $S.processed_unique_events
    )

    Assert-Check "${Prefix}_LATENCY_ORDER" (
        $S.p50_latency_ms -ge 0 -and
        $S.p95_latency_ms -ge
        $S.p50_latency_ms -and
        $S.p99_latency_ms -ge
        $S.p95_latency_ms -and
        $S.max_latency_ms -ge
        $S.p99_latency_ms
    )

    Assert-Check "${Prefix}_THROUGHPUT" (
        $S.effective_throughput -gt 0 -and
        $S.total_seconds -gt 0 -and
        [math]::Abs(
            (
                $S.processed_unique_events /
                $S.total_seconds
            ) - $S.effective_throughput
        ) -lt 0.0001
    )

    $ScenarioRoot = Join-Path `
        $Root $S.scenario_directory

    foreach ($File in @(
        "evidence\event_latency.csv",
        "evidence\backlog_metrics.csv",
        "evidence\publication_metrics.csv",
        "evidence\microbatch_metrics.csv",
        "evidence\streaming_progress.json",
        "evidence\scenario_manifest.json",
        "checkpoint\metadata"
    )) {

        Assert-Check "${Prefix}_EVIDENCE_$File" (
            Test-Path (
                Join-Path $ScenarioRoot $File
            ) -PathType Leaf
        )
    }

}


# ==================================================
# 05. Reliability acceptance
# ==================================================

Assert-Check "RELIABILITY_TEST_COUNT" (
    $Reliability.expected_tests -eq 3 -and
    $Reliability.completed_tests -eq 3 -and
    @($Reliability.tests).Count -eq 3
)

Assert-Check "RELIABILITY_CHECKS" (
    $Reliability.failed_checks -eq 0 -and
    $Reliability.executed_checks -eq
    $Reliability.passed_checks -and
    $Reliability.executed_checks -ge 29
)

$ExpectedTests = @(
    "watermark_boundary",
    "checkpoint_restart",
    "fault_recovery"
)

foreach ($Name in $ExpectedTests) {

    $Selected = @(
        $Reliability.tests |
            Where-Object test -eq $Name
    )

    Assert-Check "RELIABILITY_${Name}_EXISTS" (
        $Selected.Count -eq 1
    )

    $Test = $Selected[0]

    Assert-Check "RELIABILITY_${Name}_PASS" (
        $Test.status -eq "PASS" -and
        $Test.failed_checks -eq 0 -and
        $Test.passed_checks -eq
        $Test.executed_checks
    )

    foreach ($Property in $Test.checks.PSObject.Properties) {

        Assert-Check `
            "RELIABILITY_${Name}_$($Property.Name)" `
            ($Property.Value -eq $true)
    }

}


# ==================================================
# 06. Watermark verification
# ==================================================

$Watermark = @(
    $Reliability.tests |
        Where-Object test -eq "watermark_boundary"
)[0]

Assert-Check "WATERMARK_EXPECTED_IDS" (
    ($Watermark.details.output_ids -join ",") `
    -eq "1,2,3"
)

Assert-Check "WATERMARK_DROPPED_EVENTS" (
    $Watermark.details.progress_metrics.watermark_drops `
    -eq 1
)

Assert-Check "WATERMARK_INPUT_OUTPUT_BALANCE" (
    $Watermark.details.input_events -eq 6 -and
    $Watermark.details.output_events -eq 3 -and
    $Watermark.details.expected_duplicate_drops -eq 2
)


# ==================================================
# 07. Checkpoint recovery verification
# ==================================================

$Restart = @(
    $Reliability.tests |
        Where-Object test -eq "checkpoint_restart"
)[0]

Assert-Check "CHECKPOINT_QUERY_ID_PRESERVED" (
    $Restart.details.query_id_a -eq
    $Restart.details.query_id_b
)

Assert-Check "CHECKPOINT_NEW_RUN_ID" (
    $Restart.details.run_id_a -ne
    $Restart.details.run_id_b
)

Assert-Check "CHECKPOINT_FINAL_IDS" (
    ($Restart.details.output_ids -join ",") `
    -eq "101,102,103"
)


# ==================================================
# 08. Fault recovery verification
# ==================================================

$Fault = @(
    $Reliability.tests |
        Where-Object test -eq "fault_recovery"
)[0]

Assert-Check "FAULT_BATCH_NOT_COMMITTED" (
    $Fault.details.committed_before_restart `
    -eq $false
)

Assert-Check "FAULT_BATCH_RECOVERED" (
    $Fault.details.committed_after_restart `
    -eq $true
)

Assert-Check "FAULT_SINK_SHA256_PRESERVED" (
    -not [string]::IsNullOrWhiteSpace(
        $Fault.details.sink_sha256_before
    ) -and
    $Fault.details.sink_sha256_before -eq
    $Fault.details.sink_sha256_after
)

Assert-Check "FAULT_FINAL_IDS" (
    ($Fault.details.output_ids -join ",") `
    -eq "201,202"
)


# ==================================================
# 09. Performance analysis
# ==================================================

Assert-Check "INDEPENDENT_SCENARIO_RECONCILIATION" (
    $Analysis.independently_reconciled_scenarios -eq 2
)

Assert-Check "ANALYSIS_RELIABILITY_LINEAGE" (
    $Analysis.reliability_tests -eq 3 -and
    $Analysis.reliability_checks -eq
    $Reliability.passed_checks
)

Assert-Check "PERFORMANCE_SUMMARY_CSV" (
    Test-Path (
        Join-Path $Evidence `
            "streaming_performance_summary.csv"
    ) -PathType Leaf
)

$Charts = @($Analysis.charts)

Assert-Check "CHART_INVENTORY" (
    $Analysis.generated_charts -eq 7 -and
    $Charts.Count -eq 7 -and
    @(
        $Charts |
            Select-Object -ExpandProperty file -Unique
    ).Count -eq 7
)

foreach ($Chart in $Charts) {

    $Path = Join-Path `
        "$Evidence\charts" $Chart.file

    Assert-Check "CHART_$($Chart.file)" (
        (Test-Path $Path -PathType Leaf) -and
        (Get-Item $Path).Length -eq
        $Chart.size_bytes
    )
}


# ==================================================
# 10. Final acceptance manifest
# ==================================================

$Summary = [PSCustomObject]@{

    project = "SMART_ENERGY_BIGDATA"

    module = "M18"

    streaming_version = "2.0.0"

    benchmark_run_id = $Benchmark.run_id

    reliability_run_id = $Reliability.run_id

    source_storage = "HDFS"

    streaming_storage = "LOCAL"

    source_path = $Benchmark.source_path

    streaming_type = "FILE_BASED_STRUCTURED_STREAMING"

    scenarios = 2

    target_rates = @(100, 1000)

    input_events_per_scenario = 12000

    unique_events_per_scenario = 11894

    duplicate_rows_per_scenario = 106

    benchmark_checks = 16

    independently_reconciled_scenarios = 2

    identical_replay_input = $true

    identical_output_event_ids = $true

    reliability_tests = 3

    reliability_checks = $Reliability.passed_checks

    watermark_boundary_test = "PASS"

    checkpoint_restart_test = "PASS"

    fault_recovery_test = "PASS"

    generated_charts = 7

    performance = @($Analysis.performance)

    reliability = @($Reliability.tests)

    acceptance_checks = $Checks.Count

    acceptance_passed = $Checks.Count

    acceptance_failed = 0

    checks = @($Checks.ToArray())

    limitations = @(
        $Benchmark.limitations
    ) + @(
        "No sustained 1000 events/s processing proof",
        "No physical node failure test",
        "No malformed JSON reliability test",
        "File streaming substitution subject to academic approval"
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

$Output = Join-Path `
    $Evidence "M18_final_acceptance.json"

$Summary |
    ConvertTo-Json -Depth 40 |
    Set-Content $Output -Encoding UTF8


# ==================================================
# 11. Display acceptance result
# ==================================================

$Summary |
    Select-Object `
        module,
        streaming_version,
        scenarios,
        benchmark_checks,
        independently_reconciled_scenarios,
        reliability_tests,
        reliability_checks,
        generated_charts,
        acceptance_checks,
        acceptance_passed,
        acceptance_failed,
        duration_seconds,
        status |
    Format-List

$Summary.performance |
    Select-Object `
        target_rate,
        actual_replay_rate,
        effective_throughput,
        p95_latency_ms,
        max_observed_backlog,
        final_observed_backlog,
        status |
    Format-Table -AutoSize

Write-Host "Evidence: $Output"

Write-Host "M18_08_FINAL_ACCEPTANCE_PASS" `
    -ForegroundColor Green

Write-Host "M18_ADVANCED_STREAMING_BENCHMARK_PASS" `
    -ForegroundColor Green