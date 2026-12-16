$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Local = Get-Content `
    "$Root\04_data\LARGE\gold\anomaly_manifest.json" `
    -Raw | ConvertFrom-Json

$Hdfs = Get-Content `
    "$Root\06_tests\evidence\M15\anomaly_hdfs_LARGE.json" `
    -Raw | ConvertFrom-Json

if (
    $Local.status -ne "PASS" -or
    $Hdfs.status -ne "PASS"
) {

    throw "Anomaly manifest is not PASS"

}

$Results = New-Object System.Collections.ArrayList

function Compare-Metric {

    param(

        [string]$Name,

        $A,

        $B,

        [double]$Tolerance = 0

    )

    $Matched = $false
    $Difference = $null

    if (
        $null -ne $A -and
        $null -ne $B
    ) {

        $Difference = [math]::Abs(
            [double]$A - [double]$B
        )

        $Matched = (
            $Difference -le $Tolerance
        )

    }

    [void]$Results.Add(

        [PSCustomObject]@{

            Metric = $Name

            LOCAL = $A

            HDFS = $B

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

# 01. Compare pipeline statistics

$Fields = @(

    "source_rows",

    "capacity_alerts",

    "statistical_alerts",

    "power_anomalies",

    "baseline_ready_rows",

    "reset_events"

)

foreach ($Field in $Fields) {

    Compare-Metric `
        $Field `
        $Local.$Field `
        $Hdfs.$Field

}

# 02. Compare evaluation metrics

$Detectors = @(

    "RESET_DETECTOR",

    "CAPACITY_SPIKE",

    "STATISTICAL_SPIKE",

    "COMBINED_POWER"

)

foreach ($Detector in $Detectors) {

    $A = @(

        $Local.evaluation |
            Where-Object detector -eq $Detector

    )

    $B = @(

        $Hdfs.evaluation |
            Where-Object detector -eq $Detector

    )

    if (
        $A.Count -ne 1 -or
        $B.Count -ne 1
    ) {

        throw "Invalid detector inventory: $Detector"

    }

    if ($A[0].truth_type -ne $B[0].truth_type) {

        throw "Truth type mismatch: $Detector"

    }

    foreach ($Field in @(

        "tp",

        "fp",

        "fn",

        "tn"

    )) {

        Compare-Metric `
            "$Detector.$Field" `
            $A[0].$Field `
            $B[0].$Field

    }

    foreach ($Field in @(

        "precision",

        "recall",

        "f1_score"

    )) {

        Compare-Metric `
            "$Detector.$Field" `
            $A[0].$Field `
            $B[0].$Field `
            0.000000000001

    }

}

# 03. Export evidence

$Results | Format-Table `
    Metric, LOCAL, HDFS, Difference, Status `
    -AutoSize

$Results | Export-Csv `
    "$Root\06_tests\evidence\M15\anomaly_reconciliation_LARGE.csv" `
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
    $Results.Count -ne 34
) {

    throw "Anomaly reconciliation failed"

}

Write-Host `
    "M15_10_ANOMALY_RECONCILIATION_PASS" `
    -ForegroundColor Green