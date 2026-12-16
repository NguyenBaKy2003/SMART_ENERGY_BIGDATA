$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Local = Get-Content `
    "$Root\04_data\LARGE\gold\cost_manifest.json" `
    -Raw | ConvertFrom-Json

$Hdfs = Get-Content `
    "$Root\06_tests\evidence\M15\cost_hdfs_LARGE.json" `
    -Raw | ConvertFrom-Json

if (
    $Local.status -ne "PASS" -or
    $Hdfs.status -ne "PASS"
) {
    throw "Cost manifest is not PASS"
}

$Results = New-Object System.Collections.ArrayList

function Compare-Metric {

    param(

        [string]$Name,

        $A,

        $B,

        [bool]$FloatingPoint = $false

    )

    $Matched = $false
    $Difference = $null
    $Tolerance = $null

    if (
        $null -ne $A -and
        $null -ne $B
    ) {

        $Difference = [math]::Abs(
            [double]$A - [double]$B
        )

        if ($FloatingPoint) {

            $Tolerance = [math]::Max(

                0.000001,

                [math]::Abs(
                    [double]$A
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

# 01. Integer fields

foreach ($Field in @(

    "source_rows",

    "costed_intervals"

)) {

    Compare-Metric `
        $Field `
        $Local.$Field `
        $Hdfs.$Field

}

# 02. Floating-point metrics

foreach ($Field in @(

    "total_estimated_cost_vnd",

    "observed_consumption_kwh",

    "costed_kwh",

    "uncosted_kwh"

)) {

    Compare-Metric `
        $Field `
        $Local.$Field `
        $Hdfs.$Field `
        $true

}

# 03. Cost Status

$StatusKeys = @(

    $Local.cost_status.PSObject.Properties.Name

    $Hdfs.cost_status.PSObject.Properties.Name

) | Sort-Object -Unique

foreach ($Key in $StatusKeys) {

    Compare-Metric `
        "cost_status.$Key" `
        $Local.cost_status.$Key `
        $Hdfs.cost_status.$Key

}

# 04. Gold Cost datasets

foreach ($Name in @(

    "gold_cost_daily",

    "gold_cost_zone",

    "gold_cost_customer",

    "gold_cost_band"

)) {

    Compare-Metric `
        $Name `
        $Local.gold_datasets.$Name `
        $Hdfs.gold_datasets.$Name

}

# 05. Export evidence

$Results | Format-Table `
    Metric, LOCAL, HDFS, Difference, Status `
    -AutoSize

$Results | Export-Csv `
    "$Root\06_tests\evidence\M15\cost_reconciliation_LARGE.csv" `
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

if ($Failed -gt 0) {

    throw "Cost reconciliation failed"

}

Write-Host `
    "M15_09_COST_RECONCILIATION_PASS" `
    -ForegroundColor Green