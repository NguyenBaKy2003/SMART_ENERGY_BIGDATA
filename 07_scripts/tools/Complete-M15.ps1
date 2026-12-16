$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Evidence = Join-Path `
    $Root "06_tests\evidence\M15"

$Profile = "LARGE"

$Started = Get-Date

$Checks = New-Object System.Collections.ArrayList


# =========================================================
# 01. HELPER FUNCTIONS
# =========================================================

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

    [void]$Checks.Add(
        [PSCustomObject]@{
            check  = $Name
            status = $Status
            detail = $Detail
        }
    )

    if (-not $Condition) {

        Write-Host "[FAIL] $Name : $Detail" `
            -ForegroundColor Red

        throw "Acceptance check failed: $Name"

    }

    Write-Host "[PASS] $Name : $Detail" `
        -ForegroundColor Green
}


function Read-Manifest {

    param([string]$Name)

    $Path = Join-Path $Evidence $Name

    if (-not (Test-Path $Path -PathType Leaf)) {
        throw "Missing manifest: $Name"
    }

    $Manifest = Get-Content `
        $Path -Raw | ConvertFrom-Json

    Assert-Check `
        "MANIFEST_$Name" `
        ($Manifest.status -eq "PASS") `
        $Manifest.status

    return $Manifest
}


function Test-Close {

    param(
        [double]$A,
        [double]$B,
        [double]$Tolerance = 0.01
    )

    return (
        [math]::Abs($A - $B) -le $Tolerance
    )
}


# =========================================================
# 02. ACCEPTANCE HEADER
# =========================================================

Clear-Host

Write-Host "============================================"
Write-Host " SMART ENERGY BIG DATA - M15 ACCEPTANCE"
Write-Host "============================================"

Write-Host "Profile : $Profile"
Write-Host "Project : $Root"
Write-Host ""


try {

    # =====================================================
    # 03. LOAD ACCEPTED MANIFESTS
    # =====================================================

    $Storage = Read-Manifest `
        "storage_manifest.json"

    $Bronze = Read-Manifest `
        "bronze_hdfs_LARGE.json"

    $Quality = Read-Manifest `
        "quality_hdfs_LARGE.json"

    $Consumption = Read-Manifest `
        "consumption_hdfs_LARGE.json"

    $Aggregation = Read-Manifest `
        "aggregation_hdfs_LARGE.json"

    $Cost = Read-Manifest `
        "cost_hdfs_LARGE.json"

    $Anomaly = Read-Manifest `
        "anomaly_hdfs_LARGE.json"

    $Serving = Read-Manifest `
        "serving_export_LARGE.json"

    $DuckDB = Read-Manifest `
        "serving_integration_LARGE.json"

    $Metadata = Read-Manifest `
        "serving_metadata_LARGE.json"

    $Dashboard = Read-Manifest `
        "dashboard_hdfs_manifest.json"

    $GoldRecon = Read-Manifest `
        "full_reconciliation_gold_LARGE.json"

    $CoreRecon = Read-Manifest `
        "full_reconciliation_core_LARGE.json"

    $Timestamp = Read-Manifest `
        "timestamp_validation_LARGE.json"

    $Health = Read-Manifest `
        "hdfs_health_manifest.json"

    $Reconciliation = Read-Manifest `
        "full_reconciliation_summary.json"


    # =====================================================
    # 04. PIPELINE LINEAGE
    # =====================================================

    Assert-Check `
        "QUALITY_BRONZE_LINEAGE" `
        (
            $null -ne $Quality.bronze_batch_id -and
            $Quality.bronze_batch_id -eq $Bronze.batch_id
        ) `
        $Bronze.batch_id

    Assert-Check `
        "CONSUMPTION_QUALITY_LINEAGE" `
        (
            $null -ne $Consumption.quality_batch_id -and
            $Consumption.quality_batch_id -eq $Quality.batch_id
        ) `
        $Quality.batch_id

    Assert-Check `
        "AGGREGATION_CONSUMPTION_LINEAGE" `
        (
            $Aggregation.consumption_batch_id -eq
            $Consumption.batch_id
        ) `
        $Consumption.batch_id

    Assert-Check `
        "COST_CONSUMPTION_LINEAGE" `
        (
            $Cost.consumption_batch_id -eq
            $Consumption.batch_id
        ) `
        $Consumption.batch_id

    Assert-Check `
        "ANOMALY_CONSUMPTION_LINEAGE" `
        (
            $Anomaly.consumption_batch_id -eq
            $Consumption.batch_id
        ) `
        $Consumption.batch_id

    Assert-Check `
        "DUCKDB_SERVING_LINEAGE" `
        (
            $DuckDB.serving_run_id -eq
            $Serving.run_id
        ) `
        $Serving.run_id

    Assert-Check `
        "METADATA_SERVING_LINEAGE" `
        (
            $Metadata.serving_run_id -eq
            $Serving.run_id
        ) `
        $Serving.run_id


    # =====================================================
    # 05. DATA VOLUME ACCEPTANCE
    # =====================================================

    Assert-Check `
        "RAW_SOURCE_VOLUME" `
        ($Quality.source_rows -eq 5760000) `
        $Quality.source_rows

    Assert-Check `
        "CLEAN_ROW_VOLUME" `
        ($Quality.clean_rows -eq 5702400) `
        $Quality.clean_rows

    Assert-Check `
        "QUARANTINE_VOLUME" `
        ($Quality.quarantine_rows -eq 57600) `
        $Quality.quarantine_rows

    Assert-Check `
        "QUALITY_ROW_BALANCE" `
        (
            $Quality.source_rows -eq
            (
                $Quality.clean_rows +
                $Quality.quarantine_rows
            )
        ) `
        "Input = Clean + Quarantine"

    Assert-Check `
        "CONSUMPTION_ROW_VOLUME" `
        ($Consumption.rows -eq $Quality.clean_rows) `
        $Consumption.rows

    Assert-Check `
        "COST_ROW_VOLUME" `
        ($Cost.target_rows -eq $Consumption.rows) `
        $Cost.target_rows

    Assert-Check `
        "ANOMALY_ROW_VOLUME" `
        ($Anomaly.target_rows -eq $Consumption.rows) `
        $Anomaly.target_rows

    Assert-Check `
        "VALID_INTERVAL_COUNT" `
        ($Consumption.valid_intervals -eq 5614998) `
        $Consumption.valid_intervals


    # =====================================================
    # 06. GOLD DATA ACCEPTANCE
    # =====================================================

    $GoldDatasetCount = (
        $Aggregation.gold_dataset_count +
        $Cost.gold_dataset_count +
        $Anomaly.gold_dataset_count
    )

    $GoldRows = (
        $Aggregation.total_gold_rows +
        $Cost.total_gold_rows +
        $Anomaly.total_gold_rows
    )

    Assert-Check `
        "GOLD_DATASET_COUNT" `
        ($GoldDatasetCount -eq 13) `
        $GoldDatasetCount

    Assert-Check `
        "GOLD_ROW_VOLUME" `
        ($GoldRows -eq 390800) `
        $GoldRows

    Assert-Check `
        "SERVING_ROW_VOLUME" `
        ($Serving.total_rows -eq $GoldRows) `
        $Serving.total_rows

    Assert-Check `
        "SERVING_DATASET_COUNT" `
        ($Serving.dataset_count -eq $GoldDatasetCount) `
        $Serving.dataset_count

    Assert-Check `
        "SERVING_CHECKSUM" `
        ($Serving.checksum_match -eq $true) `
        "SHA256"

    Assert-Check `
        "SERVING_SCHEMA" `
        ($Serving.schema_match -eq $true) `
        "Schema readback"


    # =====================================================
    # 07. TEST ACCEPTANCE
    # =====================================================

    Assert-Check `
        "DUCKDB_INTEGRATION" `
        (
            $DuckDB.expected_checks -eq 43 -and
            $DuckDB.executed_checks -eq 43 -and
            $DuckDB.passed -eq 43 -and
            $DuckDB.failed -eq 0
        ) `
        "$($DuckDB.passed)/43"

    Assert-Check `
        "DASHBOARD_INTEGRATION" `
        (
            $Dashboard.expected_tests -eq 32 -and
            $Dashboard.executed_tests -eq 32 -and
            $Dashboard.passed -eq 32 -and
            $Dashboard.failed -eq 0
        ) `
        "$($Dashboard.passed)/32"

    Assert-Check `
        "GOLD_RECONCILIATION" `
        (
            $GoldRecon.passed -eq 13 -and
            $GoldRecon.failed -eq 0
        ) `
        "13/13"

    Assert-Check `
        "CORE_RECONCILIATION" `
        (
            $CoreRecon.passed -eq 7 -and
            $CoreRecon.failed -eq 0
        ) `
        "7/7"

    Assert-Check `
        "FULL_RECONCILIATION" `
        (
            $Reconciliation.passed_datasets -eq 20 -and
            $Reconciliation.failed_datasets -eq 0 -and
            $Reconciliation.mismatched_rows -eq 0
        ) `
        "20/20 - Zero mismatched rows"

    Assert-Check `
        "TIMESTAMP_VALIDATION" `
        (
            $Timestamp.passed -eq 7 -and
            $Timestamp.failed -eq 0
        ) `
        "7/7"


    # =====================================================
    # 08. BUSINESS KPI ACCEPTANCE
    # =====================================================

    $ExpectedEnergy = [double](
        $Consumption.total_consumption_kwh
    )

    Assert-Check `
        "ENERGY_AGGREGATION" `
        (
            Test-Close `
                $ExpectedEnergy `
                $Aggregation.total_consumption_kwh `
                0.01
        ) `
        $Aggregation.total_consumption_kwh

    Assert-Check `
        "ENERGY_COST_RECONCILIATION" `
        (
            Test-Close `
                $ExpectedEnergy `
                $Cost.observed_consumption_kwh `
                0.01
        ) `
        $Cost.observed_consumption_kwh

    Assert-Check `
        "COSTED_ENERGY_BALANCE" `
        (
            Test-Close `
                $Cost.observed_consumption_kwh `
                ($Cost.costed_kwh + $Cost.uncosted_kwh) `
                0.01
        ) `
        "Observed = Costed + Uncosted"

    Assert-Check `
        "COSTED_INTERVALS" `
        (
            $Cost.costed_intervals -eq
            $Consumption.valid_intervals
        ) `
        $Cost.costed_intervals

    Assert-Check `
        "CAPACITY_ALERTS_RECONCILIATION" `
        (
            $Consumption.capacity_alerts -eq
            $Anomaly.capacity_alerts
        ) `
        $Anomaly.capacity_alerts

    Assert-Check `
        "READING_COVERAGE" `
        (
            Test-Close `
                $Aggregation.reading_coverage `
                0.99 `
                0.000000001
        ) `
        $Aggregation.reading_coverage


    # =====================================================
    # 09. PHYSICAL HDFS HEALTH
    # =====================================================

    Write-Host ""
    Write-Host "===== HDFS PHYSICAL VALIDATION ====="

    $Fsck = docker exec smart-energy-namenode `
        hdfs fsck /smart_energy

    $FsckCode = $LASTEXITCODE

    $FsckText = $Fsck -join "`n"

    $Fsck | Set-Content `
        "$Evidence\final_hdfs_fsck.txt" `
        -Encoding UTF8

    Assert-Check `
        "HDFS_HEALTHY" `
        (
            $FsckCode -eq 0 -and
            $FsckText -match "Status:\s+HEALTHY"
        ) `
        "/smart_energy"

    Assert-Check `
        "HDFS_ZERO_MISSING_BLOCKS" `
        (
            $FsckText -match "Missing blocks:\s+0\b"
        ) `
        "0"

    Assert-Check `
        "HDFS_ZERO_CORRUPT_BLOCKS" `
        (
            $FsckText -match "Corrupt blocks:\s+0\b"
        ) `
        "0"

    Assert-Check `
        "HDFS_ZERO_UNDER_REPLICATED" `
        (
            $FsckText -match "Under-replicated blocks:\s+0\b"
        ) `
        "0"


    # =====================================================
    # 10. STORAGE INVENTORY
    # =====================================================

    $Count = docker exec smart-energy-namenode `
        hdfs dfs -count /smart_energy

    $CountCode = $LASTEXITCODE

    if ($CountCode -ne 0) {
        throw "HDFS count failed"
    }

    $CountText = $Count -join "`n"

    if (
        $CountText -notmatch `
        '(?m)^\s*(\d+)\s+(\d+)\s+(\d+)\s+/smart_energy\s*$'
    ) {
        throw "Unable to parse HDFS storage inventory"
    }

    $TotalDirectories = [long]$Matches[1]

    $TotalFiles = [long]$Matches[2]

    $TotalBytes = [long]$Matches[3]

    Assert-Check `
        "HDFS_STORAGE_INVENTORY" `
        (
            $TotalDirectories -gt 0 -and
            $TotalFiles -gt 0 -and
            $TotalBytes -gt 0
        ) `
        "$TotalBytes bytes"

    $Du = docker exec smart-energy-namenode `
        hdfs dfs -du /smart_energy

    if ($LASTEXITCODE -ne 0) {
        throw "HDFS storage breakdown failed"
    }

    $Inventory = foreach ($Line in $Du) {

        if (
            $Line -match '^\s*(\d+)\s+(\d+)\s+(.+)$'
        ) {

            [PSCustomObject]@{

                layer = (
                    $Matches[3].Split("/")[-1]
                )

                path = $Matches[3]

                logical_bytes = [long]$Matches[1]

                physical_bytes = [long]$Matches[2]

                size_mib = [math]::Round(
                    [long]$Matches[1] / 1MB, 4
                )

            }

        }

    }

    $Inventory |
        Export-Csv `
            "$Evidence\final_hdfs_inventory.csv" `
            -NoTypeInformation `
            -Encoding UTF8

    $Inventory |
        Format-Table -AutoSize


    # =====================================================
    # 11. FINAL ACCEPTANCE MANIFEST
    # =====================================================

    $Detector = @(
        $Anomaly.evaluation |
            Where-Object detector -eq "CAPACITY_SPIKE"
    )

    Assert-Check `
        "CAPACITY_DETECTOR_INVENTORY" `
        ($Detector.Count -eq 1) `
        "CAPACITY_SPIKE"

    $Summary = [PSCustomObject]@{

        project = "SMART_ENERGY_BIGDATA"

        version = "1.1.0"

        module = "M15.14"

        profile = $Profile

        acceptance_scope = "HDFS_BATCH_DATA_LAKE"

        infrastructure = @{

            storage = "HDFS"

            hadoop_version = "3.3.4"

            spark_version = "3.5.3"

            spark_execution_mode = "local[4]"

            namenodes = 1

            datanodes = 1

            replication = 1

            fault_tolerance_tested = $false

        }

        data_volume = @{

            raw_rows = $Quality.source_rows

            clean_rows = $Quality.clean_rows

            quarantine_rows = $Quality.quarantine_rows

            valid_intervals = $Consumption.valid_intervals

            gold_datasets = $GoldDatasetCount

            gold_rows = $GoldRows

            serving_parquet_files = (
                $Serving.total_parquet_files
            )

        }

        storage_inventory = @{

            total_directories = $TotalDirectories

            total_files = $TotalFiles

            total_bytes = $TotalBytes

            total_mib = [math]::Round(
                $TotalBytes / 1MB, 4
            )

            total_gib = [math]::Round(
                $TotalBytes / 1GB, 4
            )

            serving_mib = $Serving.total_mib

            layers = @($Inventory)

        }

        business_kpis = @{

            expected_readings = (
                $Aggregation.coverage.expected_readings
            )

            observed_readings = (
                $Aggregation.coverage.observed_readings
            )

            missing_readings = (
                $Aggregation.coverage.missing_readings
            )

            reading_coverage = (
                $Aggregation.reading_coverage
            )

            valid_slot_coverage = (
                $Aggregation.valid_slot_coverage
            )

            total_consumption_kwh = (
                $Aggregation.total_consumption_kwh
            )

            total_estimated_cost_vnd = (
                $Cost.total_estimated_cost_vnd
            )

            capacity_alerts = (
                $Anomaly.capacity_alerts
            )

            statistical_alerts = (
                $Anomaly.statistical_alerts
            )

            power_anomalies = (
                $Anomaly.power_anomalies
            )

            maximum_zone_peak = (
                $Timestamp.maximum_zone_peak
            )

            capacity_detector = $Detector[0]

        }

        acceptance = @{

            upstream_manifests = (
                $Reconciliation.upstream_manifests
            )

            reconciled_datasets = (
                $Reconciliation.passed_datasets
            )

            mismatched_rows = (
                $Reconciliation.mismatched_rows
            )

            duckdb_tests = $DuckDB.passed

            dashboard_tests = $Dashboard.passed

            timestamp_tests = $Timestamp.passed

            hdfs_health = "HEALTHY"

            final_checks = $Checks.Count

            final_passed = @(
                $Checks |
                    Where-Object status -eq "PASS"
            ).Count

            final_failed = 0

        }

        limitations = @(

            "Single-node HDFS with replication 1"

            "Spark local mode, not distributed cluster"

            "Synthetic electricity data only"

            "Estimated costs are not real invoices"

            "Streaming currently uses LOCAL storage"

            "Controlled S/M/L benchmark pending"

            "Advanced streaming benchmark pending"

        )

        checks = @($Checks)

        duration_seconds = [math]::Round(
            ((Get-Date) - $Started).TotalSeconds,
            3
        )

        checked_at_utc = (
            (Get-Date).ToUniversalTime().ToString("o")
        )

        status = "PASS"

    }

    $FinalPath = Join-Path `
        $Evidence "M15_final_acceptance.json"

    $Summary |
        ConvertTo-Json -Depth 20 |
        Set-Content `
            $FinalPath `
            -Encoding UTF8


    # =====================================================
    # 12. FINAL REPORT
    # =====================================================

    Write-Host ""
    Write-Host "============================================"
    Write-Host " M15 FINAL ACCEPTANCE SUMMARY"
    Write-Host "============================================"

    Write-Host "Status       : PASS"
    Write-Host "Final Checks : $($Checks.Count)"
    Write-Host "Gold Datasets: $GoldDatasetCount"
    Write-Host "Gold Rows    : $GoldRows"
    Write-Host "HDFS Files   : $TotalFiles"
    Write-Host "Storage Bytes: $TotalBytes"
    Write-Host "Reconciliation: 20/20"
    Write-Host "DuckDB Tests  : 43/43"
    Write-Host "Dashboard     : 32/32"
    Write-Host "Evidence      : $FinalPath"

    Write-Host ""

    Write-Host "M15_14_FINAL_ACCEPTANCE_PASS" `
        -ForegroundColor Green

    Write-Host "M15_HDFS_DATA_LAKE_INTEGRATION_PASS" `
        -ForegroundColor Green

}
catch {

    $Failure = [PSCustomObject]@{

        module = "M15.14"

        profile = $Profile

        status = "FAIL"

        error = $_.Exception.Message

        checks = @($Checks)

        checked_at_utc = (
            (Get-Date).ToUniversalTime().ToString("o")
        )

    }

    $Failure |
        ConvertTo-Json -Depth 10 |
        Set-Content `
            "$Evidence\M15_final_acceptance_failed.json" `
            -Encoding UTF8

    throw
}