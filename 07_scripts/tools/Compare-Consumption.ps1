$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Local = Get-Content `
    "$Root\04_data\LARGE\silver\consumption_manifest.json" `
    -Raw | ConvertFrom-Json

$Hdfs = Get-Content `
    "$Root\06_tests\evidence\M15\consumption_hdfs_LARGE.json" `
    -Raw | ConvertFrom-Json

if (
    $Local.status -ne "PASS" -or
    $Hdfs.status -ne "PASS"
) {
    throw "Consumption manifest status is not PASS"
}

$IntegerFields = @(

    "rows",

    "valid_intervals",

    "capacity_alerts"

)

$DoubleFields = @(

    "total_consumption_kwh",

    "unallocated_gap_kwh",

    "max_meter_kw",

    "mean_meter_kw"

)

$Results = @()

foreach ($Field in $IntegerFields) {

    $A = $Local.$Field
    $B = $Hdfs.$Field

    $Valid = (
        $null -ne $A -and
        $null -ne $B
    )

    $Matched = (
        $Valid -and $A -eq $B
    )

    $Results += [PSCustomObject]@{

        Metric = $Field

        LOCAL = $A

        HDFS = $B

        Difference = if ($Valid) {
            [math]::Abs(
                [double]$A - [double]$B
            )
        } else {
            $null
        }

        Tolerance = 0

        Status = if ($Matched) {
            "PASS"
        } else {
            "FAIL"
        }

    }

}

foreach ($Field in $DoubleFields) {

    $A = $Local.$Field
    $B = $Hdfs.$Field

    if (
        $null -eq $A -or
        $null -eq $B
    ) {

        $Results += [PSCustomObject]@{

            Metric = $Field
            LOCAL = $A
            HDFS = $B
            Difference = $null
            Tolerance = $null
            Status = "FAIL"

        }

        continue

    }

    $A = [double]$A
    $B = [double]$B

    $Difference = [math]::Abs(
        $A - $B
    )

    $Tolerance = [math]::Max(

        0.000001,

        [math]::Abs($A) * 0.00000001

    )

    $Matched = (
        $Difference -le $Tolerance
    )

    $Results += [PSCustomObject]@{

        Metric = $Field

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

}

$Results | Format-Table -AutoSize

$Results | Export-Csv `
    "$Root\06_tests\evidence\M15\consumption_reconciliation_LARGE.csv" `
    -NoTypeInformation `
    -Encoding UTF8

$Failed = @(
    $Results |
        Where-Object Status -eq "FAIL"
).Count

$Passed = @(
    $Results |
        Where-Object Status -eq "PASS"
).Count

Write-Host ""
Write-Host "Total checks: $($Results.Count)"
Write-Host "Passed      : $Passed"
Write-Host "Failed      : $Failed"

if ($Failed -gt 0) {

    throw "Consumption reconciliation failed"

}

Write-Host `
    "M15_07_CONSUMPTION_RECONCILIATION_PASS" `
    -ForegroundColor Green