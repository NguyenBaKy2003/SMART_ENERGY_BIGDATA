$ErrorActionPreference = "Stop"

$Root = (
    Resolve-Path "$PSScriptRoot\..\.."
).Path

$Local = Get-Content `
    "$Root\04_data\LARGE\silver\quality_manifest.json" `
    -Raw | ConvertFrom-Json

$Hdfs = Get-Content `
    "$Root\06_tests\evidence\M15\quality_hdfs_LARGE.json" `
    -Raw | ConvertFrom-Json

if (
    $Local.status -ne "PASS" -or
    $Hdfs.status -ne "PASS"
) {
    throw "Quality manifest status is not PASS"
}

$Results = New-Object System.Collections.ArrayList

function Compare-Metric {

    param(
        [string]$Name,
        $LocalValue,
        $HdfsValue
    )

    $Matched = (
        $null -ne $LocalValue -and
        $null -ne $HdfsValue -and
        $LocalValue -eq $HdfsValue
    )

    [void]$Results.Add(
        [PSCustomObject]@{
            Metric = $Name
            LOCAL = $LocalValue
            HDFS = $HdfsValue
            Status = if ($Matched) {
                "PASS"
            } else {
                "FAIL"
            }
        }
    )

}

# 01. Row counts

foreach ($Field in @(
    "source_rows",
    "clean_rows",
    "quarantine_rows"
)) {

    Compare-Metric `
        $Field `
        $Local.$Field `
        $Hdfs.$Field

}

# 02. Nested metric groups

$Groups = @(
    "quality_status",
    "reject_reasons",
    "quality_statistics"
)

foreach ($Group in $Groups) {

    $LocalGroup = $Local.$Group
    $HdfsGroup = $Hdfs.$Group

    $Keys = @(
        $LocalGroup.PSObject.Properties.Name
        $HdfsGroup.PSObject.Properties.Name
    ) | Sort-Object -Unique

    foreach ($Key in $Keys) {

        Compare-Metric `
            "$Group.$Key" `
            $LocalGroup.$Key `
            $HdfsGroup.$Key

    }

}

# 03. Report

$Results | Format-Table -AutoSize

$Results | Export-Csv `
    "$Root\06_tests\evidence\M15\quality_reconciliation_LARGE.csv" `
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

    throw "Silver quality reconciliation failed"

}

Write-Host `
    "M15_06_SILVER_RECONCILIATION_PASS" `
    -ForegroundColor Green