$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Local = Get-Content `
    "$Root\04_data\LARGE\gold\aggregation_manifest.json" `
    -Raw | ConvertFrom-Json

$Hdfs = Get-Content `
    "$Root\06_tests\evidence\M15\aggregation_hdfs_LARGE.json" `
    -Raw | ConvertFrom-Json

if (
    $Local.status -ne "PASS" -or
    $Hdfs.status -ne "PASS"
) {
    throw "Aggregation manifest is not PASS"
}

$Results = New-Object System.Collections.ArrayList

function Compare-Metric {

    param(
        [string]$Name,
        $LocalValue,
        $HdfsValue,
        [bool]$FloatingPoint = $false
    )

    $Matched = $false
    $Difference = $null
    $Tolerance = $null

    if (
        $null -ne $LocalValue -and
        $null -ne $HdfsValue
    ) {

        $Difference = [math]::Abs(
            [double]$LocalValue -
            [double]$HdfsValue
        )

        if ($FloatingPoint) {

            $Tolerance = [math]::Max(
                0.000001,
                [math]::Abs(
                    [double]$LocalValue
                ) * 0.000000001
            )

        }
        else {

            $Tolerance = 0

        }

        $Matched = (
            $Difference -le $Tolerance
        )

    }

    [void]$Results.Add(
        [PSCustomObject]@{

            Metric = $Name

            LOCAL = $LocalValue

            HDFS = $HdfsValue

            Difference = $Difference

            Tolerance = $Tolerance

            Status = if ($Matched) {
                "PASS"
            } else {
                "FAIL"
            }

        }
    )

}

# 01. Source rows

Compare-Metric `
    "source_rows" `
    $Local.source_rows `
    $Hdfs.source_rows

# 02. Six Gold datasets

$Names = @(

    "gold_daily",

    "gold_zone_daily",

    "gold_customer_daily",

    "gold_meter_daily",

    "gold_zone_interval",

    "gold_zone_peak"

)

foreach ($Name in $Names) {

    Compare-Metric `
        $Name `
        $Local.gold_datasets.$Name `
        $Hdfs.gold_datasets.$Name

}

# 03. Coverage metrics

$CoverageFields = @(

    "expected_readings",

    "observed_readings",

    "missing_readings",

    "valid_intervals"

)

foreach ($Field in $CoverageFields) {

    Compare-Metric `
        "coverage.$Field" `
        $Local.coverage.$Field `
        $Hdfs.coverage.$Field

}

# 04. Floating-point metrics

Compare-Metric `
    "missing_rate" `
    $Local.missing_rate `
    $Hdfs.missing_rate `
    $true

Compare-Metric `
    "total_consumption_kwh" `
    $Local.total_consumption_kwh `
    $Hdfs.total_consumption_kwh `
    $true

# 05. Export reconciliation evidence

$Results | Format-Table -AutoSize

$Results | Export-Csv `
    "$Root\06_tests\evidence\M15\aggregation_reconciliation_LARGE.csv" `
    -NoTypeInformation `
    -Encoding UTF8

$Passed = @(
    $Results |
        Where-Object Status -eq "PASS"
).Count

$Failed = @(
    $Results |
        Where-Object Status -eq "FAIL"
).Count

Write-Host ""
Write-Host "Total checks: $($Results.Count)"
Write-Host "Passed      : $Passed"
Write-Host "Failed      : $Failed"

if (
    $Failed -gt 0 -or
    $Results.Count -ne 13
) {

    throw "Gold aggregation reconciliation failed"

}

Write-Host `
    "M15_08_GOLD_RECONCILIATION_PASS" `
    -ForegroundColor Green