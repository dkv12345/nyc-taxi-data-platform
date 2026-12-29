[CmdletBinding()]
param(
    [string[]]$Months = @('2025-03', '2025-04', '2025-05'),
    [switch]$Phase3Brd33,
    [switch]$Phase3Smoke,
    [string]$StartAtBatch = 'hist_2025-03',
    [switch]$Rebuild
)

$ErrorActionPreference = 'Stop'
$ProjectDir = Join-Path $PSScriptRoot '..\dbt_project'
$Dbt = Join-Path $PSScriptRoot '..\.venv\Scripts\dbt.exe'
$Python = Join-Path $PSScriptRoot '..\.venv\Scripts\python.exe'
$M2Publisher = Join-Path $PSScriptRoot 'm2_publish.py'
$M3M4Publisher = Join-Path $PSScriptRoot 'm3_m4_publish.py'
$AtomicSilverPublisher = Join-Path $PSScriptRoot 'silver_atomic_publish.py'
$M1Inventory = Join-Path $PSScriptRoot 'm1_inventory.py'
$M2Superseder = Join-Path $PSScriptRoot 'm2_supersede.py'
$BatchIdSchemaWiden = Join-Path $PSScriptRoot 'widen_silver_batch_id_schema.py'
$ManifestRoot = Join-Path $ProjectDir 'target\m1'

if (-not (Test-Path -LiteralPath $Dbt -PathType Leaf)) {
    throw "dbt executable not found: $Dbt"
}
if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
    throw "Python executable not found: $Python"
}
if (($Phase3Brd33 -or $Phase3Smoke) -and $Rebuild) {
    throw '-Phase3Brd33 and -Phase3Smoke cannot use -Rebuild. Retire only the old May batch first for full 33 UAT, or run smoke on isolated candidate.'
}
if ($Phase3Brd33 -and $Phase3Smoke) {
    throw 'Choose either -Phase3Brd33 or -Phase3Smoke, not both.'
}
if ($Months.Count -eq 0) {
    throw 'Provide at least one month in YYYY-MM format.'
}

function Publish-FailedM2 {
    param(
        [string]$Month,
        [string]$BatchId,
        [string]$SourceChecksum,
        [string]$ZoneLookupChecksum,
        [string]$Reason
    )
    $failedRunResultsPath = Join-Path $ProjectDir 'target\run_results.json'
    $attemptId = $null
    if (Test-Path -LiteralPath $failedRunResultsPath -PathType Leaf) {
        try {
            $failedRunResults = Get-Content -LiteralPath $failedRunResultsPath -Raw | ConvertFrom-Json
            $attemptId = [string]$failedRunResults.metadata.invocation_id
        }
        catch {
            $attemptId = $null
        }
    }
    if ([string]::IsNullOrWhiteSpace($attemptId)) {
        $attemptId = [guid]::NewGuid().ToString()
    }
    Write-Warning "Publishing FAILED M2 diagnostic for $BatchId ($Reason; run $attemptId)"
    & $Python $M2Publisher `
        --batch-id $BatchId `
        --source-month $Month `
        --source-checksum $SourceChecksum `
        --zone-checksum $ZoneLookupChecksum `
        --dbt-run-id $attemptId `
        --failure-reason $Reason
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "Could not publish the FAILED M2 diagnostic for $BatchId. Check AWS access and the M2 script output."
    }
}
if ($Phase3Smoke) {
    # Acceptance smoke profile:
    # 3 monthly + 1 idempotent published monthly rerun (hist_2025-04)
    # + 3 isolated daily T5 candidate validations (no promote into published Silver)
    $BatchSpecs = @(
        [pscustomobject]@{ BatchId = 'hist_2025-03'; SourceMonth = '2025-03'; BatchStart = $null; BatchEnd = $null; IncludeUnassigned = $false },
        [pscustomobject]@{ BatchId = 'hist_2025-04'; SourceMonth = '2025-04'; BatchStart = $null; BatchEnd = $null; IncludeUnassigned = $false },
        [pscustomobject]@{ BatchId = 'hist_2025-05'; SourceMonth = '2025-05'; BatchStart = $null; BatchEnd = $null; IncludeUnassigned = $false },
        [pscustomobject]@{ BatchId = 'hist_2025-04'; SourceMonth = '2025-04'; BatchStart = $null; BatchEnd = $null; IncludeUnassigned = $false },
        [pscustomobject]@{ BatchId = 'daily_2025-05-01'; SourceMonth = '2025-05'; BatchStart = '2025-05-01'; BatchEnd = '2025-05-02'; IncludeUnassigned = $true },
        [pscustomobject]@{ BatchId = 'daily_2025-05-26'; SourceMonth = '2025-05'; BatchStart = '2025-05-26'; BatchEnd = '2025-05-27'; IncludeUnassigned = $false },
        [pscustomobject]@{ BatchId = 'daily_2025-05-31'; SourceMonth = '2025-05'; BatchStart = '2025-05-31'; BatchEnd = '2025-06-01'; IncludeUnassigned = $false }
    )
}
elseif ($Phase3Brd33) {
    $BatchSpecs = @(
        [pscustomobject]@{ BatchId = 'hist_2025-03'; SourceMonth = '2025-03'; BatchStart = $null; BatchEnd = $null; IncludeUnassigned = $false },
        [pscustomobject]@{ BatchId = 'hist_2025-04'; SourceMonth = '2025-04'; BatchStart = $null; BatchEnd = $null; IncludeUnassigned = $false }
    )
    foreach ($day in 1..31) {
        $dayStart = [datetime]::new(2025, 5, $day)
        $BatchSpecs += [pscustomobject]@{
            BatchId = 'daily_{0}' -f $dayStart.ToString('yyyy-MM-dd')
            SourceMonth = '2025-05'
            BatchStart = $dayStart.ToString('yyyy-MM-dd')
            BatchEnd = $dayStart.AddDays(1).ToString('yyyy-MM-dd')
            IncludeUnassigned = ($day -eq 1)
        }
    }
    $startIndex = -1
    for ($candidateIndex = 0; $candidateIndex -lt $BatchSpecs.Count; $candidateIndex++) {
        if ($BatchSpecs[$candidateIndex].BatchId -eq $StartAtBatch) {
            $startIndex = $candidateIndex
            break
        }
    }
    if ($startIndex -lt 0) {
        throw "StartAtBatch must be one of the 33 BRD batch IDs; got $StartAtBatch."
    }
    for ($priorIndex = 0; $priorIndex -lt $startIndex; $priorIndex++) {
        $priorBatchId = [string]$BatchSpecs[$priorIndex].BatchId
        $priorM2Directory = Join-Path $ProjectDir "target\m2\batch_id=$priorBatchId"
        $priorM2Files = @(Get-ChildItem -LiteralPath $priorM2Directory -Filter 'M2_silver_manifest.json' -File -Recurse -ErrorAction SilentlyContinue)
        $hasSuccessfulPriorM2 = $false
        foreach ($priorM2File in $priorM2Files) {
            try {
                $priorM2 = Get-Content -LiteralPath $priorM2File.FullName -Raw | ConvertFrom-Json
                if ($priorM2.status -eq 'SUCCESS' -and $priorM2.batch_id -eq $priorBatchId) {
                    $hasSuccessfulPriorM2 = $true
                    break
                }
            }
            catch {
                continue
            }
        }
        if (-not $hasSuccessfulPriorM2) {
            throw "Cannot start at ${StartAtBatch}: no local successful M2 exists for prior batch $priorBatchId."
        }
    }
    if ($startIndex -gt 0) {
        Write-Host "Resuming at $StartAtBatch; verified successful M2 manifests for $startIndex earlier batch(es)."
        $BatchSpecs = @($BatchSpecs[$startIndex..($BatchSpecs.Count - 1)])
    }
}
else {
    if (@($Months | Select-Object -Unique).Count -ne $Months.Count) {
        throw 'Months must not contain duplicates.'
    }
    foreach ($month in $Months) {
        if ($month -notmatch '^20\d{2}-(0[1-9]|1[0-2])$') {
            throw "Month must use YYYY-MM format: $month"
        }
    }
    $BatchSpecs = @(
        foreach ($month in $Months) {
            [pscustomobject]@{
                BatchId = "hist_$month"
                SourceMonth = $month
                BatchStart = $null
                BatchEnd = $null
                IncludeUnassigned = $false
            }
        }
    )
}

if ($Phase3Brd33) {
    Write-Host 'Preflight: verifying that hist_2025-05 has been removed from both canonical Silver tables.'
    & $Dbt test --project-dir $ProjectDir --profiles-dir $ProjectDir --target dev --threads 1 --select phase3_daily_may_superseded_batch_absent
    if ($LASTEXITCODE -ne 0) {
        throw 'The old hist_2025-05 batch still exists in Silver. Stop here; retire only its exact May partitions, then rerun this command.'
    }
    Write-Host 'Ensuring both Hive Silver batch_id columns support 16-character daily IDs.'
    & $Python $BatchIdSchemaWiden
    if ($LASTEXITCODE -ne 0) {
        throw 'Glue Silver batch_id schema is not ready for daily IDs. No batch processing was started.'
    }
}

$executedBatches = 0
for ($index = 0; $index -lt $BatchSpecs.Count; $index++) {
    $batchSpec = $BatchSpecs[$index]
    $month = [string]$batchSpec.SourceMonth
    $batchId = [string]$batchSpec.BatchId
    $manifestPath = Join-Path $ManifestRoot "batch_id=$batchId\M1_landing_manifest.json"
    if (-not (Test-Path -LiteralPath $manifestPath -PathType Leaf)) {
        if ($batchId -like 'daily_*') {
            Write-Host "Generating and publishing M1 for $batchId from the read-only May raw file."
            & $Python $M1Inventory --batch-id $batchId --source-month $month --publish
            if ($LASTEXITCODE -ne 0) {
                throw "M1 inventory failed for $batchId with exit code $LASTEXITCODE."
            }
        }
        else {
            throw "M1 manifest is missing for $batchId`: $manifestPath"
        }
    }

    $manifest = Get-Content -LiteralPath $manifestPath -Raw | ConvertFrom-Json
    if ($manifest.status -ne 'SUCCESS' -or $manifest.batch_id -ne $batchId -or $manifest.source_month -ne $month) {
        throw "M1 manifest is not a successful match for $batchId`: $manifestPath"
    }
    if ($batchId -like 'daily_*') {
        if ($manifest.batch_scope.start -ne $batchSpec.BatchStart -or
            $manifest.batch_scope.end -ne $batchSpec.BatchEnd -or
            [bool]$manifest.batch_scope.include_unassigned -ne [bool]$batchSpec.IncludeUnassigned) {
            throw "M1 batch scope does not match the BRD 33-run plan for $batchId. Review the manifest; it will not be overwritten."
        }
    }

    $sourceObject = @($manifest.objects | Where-Object { $_.key -match "^raw/yellow_taxi/yellow_tripdata_$([regex]::Escape($month))\.parquet$" })
    $zoneObject = @($manifest.objects | Where-Object { $_.key -eq 'raw/zone_lookup/taxi_zone_lookup.csv' })
    if ($sourceObject.Count -ne 1 -or $zoneObject.Count -ne 1) {
        throw "M1 manifest must contain one taxi source and one zone lookup checksum for $month."
    }

    # YAML avoids nested JSON quotes being stripped by Windows PowerShell when
    # splatting arguments to a native executable such as dbt.exe.
    $sourceChecksum = [string]$sourceObject[0].source_sha256
    $candidateRunId = "ps_{0}_{1}" -f $batchId, ([guid]::NewGuid().ToString('N').Substring(0, 8))
    $batchMode = if ($batchId.StartsWith('daily_')) { 'daily' } else { 'monthly' }
    $zoneLookupChecksum = [string]$zoneObject[0].source_sha256
    $fullRefreshThisMonth = $Rebuild -and $index -eq 0
    if ($fullRefreshThisMonth) {
        if ($month -ne '2025-03') {
            throw '-Rebuild requires 2025-03 as its first month.'
        }
        $varsYaml = "{source_month: '$month', batch_id: '$batchId', batch_mode: '$batchMode', candidate_run_id: '$candidateRunId', source_checksum: '$sourceChecksum', zone_lookup_checksum: '$zoneLookupChecksum', allow_silver_full_refresh: true}"
    }
    else {
        $varsYaml = "{source_month: '$month', batch_id: '$batchId', batch_mode: '$batchMode', candidate_run_id: '$candidateRunId', source_checksum: '$sourceChecksum', zone_lookup_checksum: '$zoneLookupChecksum'}"
    }
    if ($batchSpec.BatchStart) {
        $includeUnassigned = if ($batchSpec.IncludeUnassigned) { 'true' } else { 'false' }
        $varsYaml = $varsYaml.TrimEnd('}') + ", batch_start: '$($batchSpec.BatchStart) 00:00:00', batch_end: '$($batchSpec.BatchEnd) 00:00:00', include_unassigned_records: $includeUnassigned}"
    }

    $commonArguments = @(
        '--project-dir', $ProjectDir,
        '--profiles-dir', $ProjectDir,
        '--vars', $varsYaml
    )

    Write-Host "Building DQ classification and publish gate for $batchId"
    & $Dbt run @commonArguments --select int_trips_dq int_publish_gate
    if ($LASTEXITCODE -ne 0) {
        $dbtExitCode = $LASTEXITCODE
        Publish-FailedM2 -Month $month -BatchId $batchId -SourceChecksum $sourceChecksum -ZoneLookupChecksum $zoneLookupChecksum -Reason 'dq_or_gate_build_failed'
        throw "DQ/gate dbt run failed for $batchId with exit code $dbtExitCode. Silver was not started."
    }

    Write-Host "Checking publish gate for $batchId"
    & $Dbt test @commonArguments --select int_publish_gate_no_block
    if ($LASTEXITCODE -ne 0) {
        Publish-FailedM2 -Month $month -BatchId $batchId -SourceChecksum $sourceChecksum -ZoneLookupChecksum $zoneLookupChecksum -Reason 'publish_gate_test_failed'
        throw "Publish gate did not pass for $batchId. Silver was not started."
    }

    Write-Host "Building isolated Silver candidate for $batchId (candidate_run_id=$candidateRunId)"
    & $Dbt run @commonArguments --select silver_candidate_trips silver_candidate_trips_quarantine
    if ($LASTEXITCODE -ne 0) {
        $dbtExitCode = $LASTEXITCODE
        Publish-FailedM2 -Month $month -BatchId $batchId -SourceChecksum $sourceChecksum -ZoneLookupChecksum $zoneLookupChecksum -Reason 'silver_candidate_dbt_run_failed'
        throw "dbt candidate failed for $batchId with exit code $dbtExitCode. Published Silver was not modified."
    }
    $silverRunResultsPath = Join-Path $ProjectDir 'target\run_results.json'
    $silverRunResults = Get-Content -LiteralPath $silverRunResultsPath -Raw | ConvertFrom-Json
    $silverRunId = [string]$silverRunResults.metadata.invocation_id
    if ([string]::IsNullOrWhiteSpace($silverRunId)) {
        throw "dbt did not write an invocation ID for $month; M2 was not published."
    }

    Write-Host "Running all 31 dbt tests on candidate for $batchId"
    & $Dbt test @commonArguments --select source:raw bronze_yellow_trips bronze_taxi_zones int_trips_dq_contract int_publish_gate_no_block silver_candidate_trips silver_candidate_trips_quarantine silver_batch_reconciliation silver_disposition_contract silver_manifest_metadata silver_trip_id_unique --exclude phase3_daily_may_superseded_batch_absent
    if ($LASTEXITCODE -ne 0) {
        Publish-FailedM2 -Month $month -BatchId $batchId -SourceChecksum $sourceChecksum -ZoneLookupChecksum $zoneLookupChecksum -Reason 'silver_tests_failed'
        throw "dbt tests failed for $batchId. Published Silver was not modified and M2 was not published."
    }
    $testRunResultsPath = Join-Path $ProjectDir 'target\run_results.json'
    $testRunResults = Get-Content -LiteralPath $testRunResultsPath -Raw | ConvertFrom-Json
    if (@($testRunResults.results).Count -ne 31 -or
        @($testRunResults.results | Where-Object { $_.status -ne 'pass' }).Count -ne 0) {
        throw "Expected exactly 31 passing dbt tests for $batchId. M2 was not published."
    }

    Write-Host "Building and publishing M2 for $batchId"
    & $Python $M2Publisher `
        --batch-id $batchId `
        --source-month $month `
        --source-checksum $sourceChecksum `
        --zone-checksum $zoneLookupChecksum `
        --dbt-run-id $silverRunId `
        --candidate-run-id $candidateRunId `
        --airflow-run-id "powershell_$silverRunId"
    if ($LASTEXITCODE -ne 0) {
        throw "M2 reconciliation/publish failed for $batchId. Published Silver was not modified."
    }

    $m2ManifestPath = Join-Path $ProjectDir "target\m2\batch_id=$batchId\run_id=$silverRunId\M2_silver_manifest.json"
    Write-Host "Publishing M3 candidate validation evidence for $batchId"
    & $Python $M3M4Publisher `
        --stage m3 `
        --m2-manifest $m2ManifestPath `
        --airflow-run-id "powershell_$silverRunId"
    if ($LASTEXITCODE -ne 0) {
        throw "M3 validation publish failed for $batchId. Published Silver was not modified."
    }

    if ($Phase3Smoke -and $batchId.StartsWith('daily_')) {
        Write-Host "Smoke mode: skipping Silver promote/M4 for daily batch $batchId so monthly hist_2025-05 in published Silver remains untouched."
        $executedBatches++
        continue
    }

    $m3ManifestPath = Join-Path $ProjectDir "target\m3\batch_id=$batchId\run_id=$silverRunId\M3_candidate_validation_manifest.json"
    Write-Host "Building complete Silver snapshot and switching one Glue pointer for $batchId"
    & $Python $AtomicSilverPublisher `
        --m2-manifest $m2ManifestPath `
        --m3-manifest $m3ManifestPath `
        --airflow-run-id "powershell_$silverRunId"
    if ($LASTEXITCODE -ne 0) {
        throw "Atomic Silver snapshot/pointer swap failed for $batchId. Previous Glue pointer remains authoritative."
    }
    $snapshotManifestPath = Join-Path $ProjectDir "target\atomic_publish\batch_id=$batchId\run_id=$silverRunId\silver_atomic_publish.json"

    & $Dbt run @commonArguments --select silver_trips silver_trips_quarantine
    if ($LASTEXITCODE -ne 0) {
        throw "Silver compatibility views failed after pointer swap for $batchId. Pointer is committed; rerun the view creation before continuing."
    }

    Write-Host "Publishing M4 publication record for $batchId"
    & $Python $M3M4Publisher `
        --stage m4 `
        --m2-manifest $m2ManifestPath `
        --m3-manifest $m3ManifestPath `
        --snapshot-manifest $snapshotManifestPath `
        --airflow-run-id "powershell_$silverRunId"
    if ($LASTEXITCODE -ne 0) {
        throw "M4 evidence publish failed for $batchId. Later batches were not started."
    }
    $executedBatches++
}

if ($BatchSpecs.Count -eq 0 -or $executedBatches -ne $BatchSpecs.Count) {
    throw "Expected $($BatchSpecs.Count) batch(es) to execute, but only $executedBatches completed."
}

if ($Phase3Smoke) {
    Write-Host "Smoke acceptance profile completed ($executedBatches/$($BatchSpecs.Count) batches): 3 monthly + 1 published idempotent rerun + 3 isolated daily T5 candidate validations."
}
elseif ($Phase3Brd33) {
    & $Python $M2Superseder
    if ($LASTEXITCODE -ne 0) {
        throw 'All daily batches passed, but the M2 supersession record was not published.'
    }
    Write-Host 'All 33 BRD Phase 3 batches completed; hist_2025-05 M2 superseded by daily M2 manifests.'
}
else {
    Write-Host "All requested Silver batches completed: $($Months -join ', ')"
}
