[CmdletBinding()]
param(
    [string[]]$Months = @('2025-03', '2025-04', '2025-05'),
    [string]$ExpectedAccountId = '539524425313',
    [string]$Database = 'nyc_taxi_sandbox',
    [string]$CleanTable = 'nhat_huy__silver_trips',
    [string]$QuarantineTable = 'nhat_huy__silver_trips_quarantine',
    [string]$ExportRoot = 'sandbox/nhat-huy/silver/exports_by_partition',
    [string]$StagingRoot = 'sandbox/nhat-huy/artifacts/silver-export-staging',
    [switch]$DryRun,
    [switch]$CleanupStaging
)

$ErrorActionPreference = 'Stop'

$Bucket = 'nyc-taxi-data-platform-central-2026'
$Region = 'ap-southeast-1'
$Catalog = 'AwsDataCatalog'
$WorkGroup = 'phase3_dev'
$AthenaOutput = 's3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/athena-results/'
$RunId = '{0}_{1}' -f (Get-Date -Format 'yyyyMMdd_HHmmss'), ([guid]::NewGuid().ToString('N').Substring(0, 8))

$CommonExportColumns = @(
    'vendor_id',
    'pickup_datetime',
    'dropoff_datetime',
    'passenger_count',
    'trip_distance_mile',
    'rate_code_id',
    'store_and_fwd_flag',
    'pu_location_id',
    'do_location_id',
    'payment_type',
    'fare_amount',
    'extra',
    'mta_tax',
    'tip_amount',
    'tolls_amount',
    'improvement_surcharge',
    'total_amount',
    'congestion_surcharge',
    'airport_fee',
    'cbd_congestion_fee',
    'source_file',
    'source_file_month',
    'pu_lookup_location_id',
    'do_lookup_location_id',
    'trip_distance_km',
    'trip_duration_min',
    'pickup_special_zone_type',
    'dropoff_special_zone_type',
    'trip_speed_kmh',
    'special_zone_type',
    'trip_id',
    'trip_id_rank',
    'is_duplicate_candidate',
    'is_pickup_null',
    'is_scope_out',
    'is_dq_evaluation_row',
    'is_source_month_mismatch',
    'is_time_invalid',
    'is_distance_invalid',
    'is_location_null',
    'is_location_unmatched',
    'dq_rule_ids',
    'dq_reason_codes',
    'dq_primary_reason',
    'dq_status',
    'dq_rule_count',
    'dq_rule_version',
    'is_common_clean',
    'is_quarantined',
    'is_scope_excluded',
    'is_special_zone',
    'is_special_pickup_zone',
    'is_special_dropoff_zone',
    'has_negative_amount',
    'is_distance_outlier',
    'is_duration_outlier',
    'is_speed_outlier',
    'is_fare_eligible',
    'is_revenue_eligible',
    'is_tip_eligible',
    'is_card_tip_eligible',
    'is_performance_eligible',
    'batch_id',
    'schema_version',
    'source_checksum',
    'zone_lookup_checksum',
    'pipeline_run_id',
    'loaded_at'
)

$Datasets = @(
    [pscustomobject]@{
        Name = 'silver_trips'
        Table = $CleanTable
        Columns = @('pickup_date') + $CommonExportColumns
        PartitionColumn = 'pickup_date'
    },
    [pscustomobject]@{
        Name = 'silver_trips_quarantine'
        Table = $QuarantineTable
        Columns = @('quarantine_record_id') + $CommonExportColumns + @('dq_scope_reason')
        PartitionColumn = 'source_file_month'
    }
)

function Invoke-AwsCli {
    param(
        [Parameter(Mandatory)]
        [string[]]$Arguments
    )

    $result = & aws @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "AWS CLI failed: aws $($Arguments[0])"
    }

    return $result
}

function Invoke-AwsJson {
    param(
        [Parameter(Mandatory)]
        [string[]]$Arguments
    )

    $raw = Invoke-AwsCli -Arguments $Arguments
    $jsonText = $raw -join [Environment]::NewLine
    if ([string]::IsNullOrWhiteSpace($jsonText)) {
        throw "AWS CLI returned empty JSON: aws $($Arguments[0])"
    }

    return ConvertFrom-Json -InputObject $jsonText
}

function Get-S3Objects {
    param(
        [Parameter(Mandatory)]
        [string]$Prefix
    )

    $response = Invoke-AwsJson -Arguments @(
        's3api', 'list-objects-v2',
        '--bucket', $Bucket,
        '--prefix', $Prefix,
        '--region', $Region,
        '--output', 'json'
    )

    if ($null -eq $response.Contents) {
        return @()
    }

    return @($response.Contents)
}

function Invoke-AthenaUnload {
    param(
        [Parameter(Mandatory)]
        [pscustomobject]$Dataset,
        [Parameter(Mandatory)]
        [string]$Month,
        [Parameter(Mandatory)]
        [string]$DestinationPrefix
    )

    $orderedColumns = @($Dataset.Columns | Where-Object { $_ -ne $Dataset.PartitionColumn }) + $Dataset.PartitionColumn
    $selectColumns = @(
        foreach ($column in $orderedColumns) {
            $quotedColumn = '"' + $column.Replace('"', '""') + '"'
            if ($column -in @('pickup_datetime', 'dropoff_datetime', 'loaded_at')) {
                "CAST($quotedColumn AS TIMESTAMP(3)) AS $quotedColumn"
            }
            else {
                $quotedColumn
            }
        }
    ) -join ",`n        "

    $partitionPredicate = if ($Dataset.PartitionColumn -eq 'pickup_date') {
        "pickup_date >= DATE '$Month-01' AND pickup_date < DATE_ADD('month', 1, DATE '$Month-01')"
    }
    else {
        "source_file_month = '$Month'"
    }

    $sql = @"
UNLOAD (
    SELECT
        $selectColumns
    FROM "$Database"."$($Dataset.Table)"
    WHERE $partitionPredicate
)
TO 's3://$Bucket/$DestinationPrefix'
WITH (
    format = 'PARQUET',
    compression = 'SNAPPY',
    partitioned_by = ARRAY['$($Dataset.PartitionColumn)']
)
"@

    if ($DryRun) {
        Write-Host "`nUNLOAD $($Dataset.Table) for partition month $Month to s3://$Bucket/$DestinationPrefix"
        Write-Host $sql
        return $null
    }

    $queryIdOutput = Invoke-AwsCli -Arguments @(
        'athena', 'start-query-execution',
        '--query-string', $sql,
        '--query-execution-context', "Catalog=$Catalog,Database=$Database",
        '--result-configuration', "OutputLocation=$AthenaOutput",
        '--work-group', $WorkGroup,
        '--region', $Region,
        '--query', 'QueryExecutionId',
        '--output', 'text'
    )
    $queryId = ([string]($queryIdOutput | Select-Object -First 1)).Trim()
    if ([string]::IsNullOrWhiteSpace($queryId)) {
        throw "Athena did not return a query execution ID for $($Dataset.Table) $Month."
    }

    $deadline = (Get-Date).AddHours(1)
    do {
        if ((Get-Date) -ge $deadline) {
            throw "Timed out waiting for Athena query $queryId."
        }

        Start-Sleep -Seconds 5
        $execution = Invoke-AwsJson -Arguments @(
            'athena', 'get-query-execution',
            '--query-execution-id', $queryId,
            '--region', $Region,
            '--output', 'json'
        )
        $status = $execution.QueryExecution.Status.State
    } while ($status -eq 'QUEUED' -or $status -eq 'RUNNING')

    if ($status -ne 'SUCCEEDED') {
        $reason = $execution.QueryExecution.Status.StateChangeReason
        throw "Athena UNLOAD $queryId for $($Dataset.Table) $Month ended as $status. $reason"
    }

    $scannedBytes = $execution.QueryExecution.Statistics.DataScannedInBytes
    Write-Host "Athena UNLOAD succeeded: $($Dataset.Table) $Month; scanned bytes=$scannedBytes"
    return $queryId
}

function Export-TableMonth {
    param(
        [Parameter(Mandatory)]
        [pscustomobject]$Dataset,
        [Parameter(Mandatory)]
        [string]$Month
    )

    $stagePrefix = "$StagingRoot/$RunId/$($Dataset.Name)/source_file_month=$Month/"
    $finalRoot = "$ExportRoot/$($Dataset.Name)/data/"
    $partitionValues = if ($Dataset.PartitionColumn -eq 'pickup_date') {
        $daysInMonth = [DateTime]::DaysInMonth([int]$Month.Substring(0, 4), [int]$Month.Substring(5, 2))
        @(1..$daysInMonth | ForEach-Object { '{0}-{1:D2}-{2:D2}' -f $Month.Substring(0, 4), [int]$Month.Substring(5, 2), $_ })
    }
    else {
        @($Month)
    }
    $finalPrefixes = @($partitionValues | ForEach-Object {
        "$finalRoot$($Dataset.PartitionColumn)=$_/"
    })

    if ($DryRun) {
        Write-Host "`nDataset: $($Dataset.Table)"
        Write-Host "Final root: s3://$Bucket/$finalRoot (partitioned by $($Dataset.PartitionColumn))"
        $null = Invoke-AthenaUnload `
            -Dataset $Dataset `
            -Month $Month `
            -DestinationPrefix $stagePrefix
        return
    }

    $existingFinalObjects = @(
        foreach ($prefix in $finalPrefixes) { Get-S3Objects -Prefix $prefix }
    )
    if ($existingFinalObjects.Count -gt 0) {
        throw "Export destination is not empty; refusing to overwrite: s3://$Bucket/$finalRoot"
    }

    $existingStageObjects = @(Get-S3Objects -Prefix $stagePrefix)
    if ($existingStageObjects.Count -gt 0) {
        throw "Unique staging destination unexpectedly exists: s3://$Bucket/$stagePrefix"
    }

    $null = Invoke-AthenaUnload `
        -Dataset $Dataset `
        -Month $Month `
        -DestinationPrefix $stagePrefix

    $stageObjects = @(
        Get-S3Objects -Prefix $stagePrefix |
            Where-Object {
                [long]$_.Size -gt 0 -and
                $_.Key -match "(?:^|/)$([regex]::Escape($Dataset.PartitionColumn))=[0-9-]+/"
            } |
            Sort-Object Key
    )
    if ($stageObjects.Count -eq 0) {
        Write-Warning "Athena UNLOAD returned no objects for $($Dataset.Table) $Month; no export was created."
        return
    }

    $createdFinalKeys = New-Object 'System.Collections.Generic.List[string]'
    try {
        for ($index = 0; $index -lt $stageObjects.Count; $index++) {
            $relativeKey = $stageObjects[$index].Key.Substring($stagePrefix.Length)
            $partitionMatch = [regex]::Match(
                $relativeKey,
                "(?:^|/)$([regex]::Escape($Dataset.PartitionColumn))=([0-9-]+)/"
            )
            if (-not $partitionMatch.Success) {
                throw "UNLOAD object is missing expected $($Dataset.PartitionColumn)= partition: $($stageObjects[$index].Key)"
            }
            $partitionValue = $partitionMatch.Groups[1].Value
            $partitionPrefix = "$finalRoot$($Dataset.PartitionColumn)=$partitionValue/"
            $partNumber = @($stageObjects[0..$index] | Where-Object {
                $_.Key -match "(?:^|/)$([regex]::Escape($Dataset.PartitionColumn))=$([regex]::Escape($partitionValue))/"
            }).Count
            $fileName = '{0}_{1}_part_{2:D4}.parquet' -f $Dataset.Name, $partitionValue, $partNumber
            $destinationKey = "$partitionPrefix$fileName"
            $sourceUri = "s3://$Bucket/$($stageObjects[$index].Key)"
            $destinationUri = "s3://$Bucket/$destinationKey"

            $null = Invoke-AwsCli -Arguments @(
                's3', 'cp', $sourceUri, $destinationUri,
                '--copy-props', 'none',
                '--only-show-errors',
                '--region', $Region
            )
            $createdFinalKeys.Add($destinationKey)
        }

        $sourceBytes = [long](($stageObjects | Measure-Object -Property Size -Sum).Sum)
        $finalObjects = @(
            foreach ($prefix in $finalPrefixes) {
                Get-S3Objects -Prefix $prefix | Where-Object { [long]$_.Size -gt 0 }
            }
        )
        if ($finalObjects.Count -ne $stageObjects.Count) {
            throw "Part count verification failed for $($Dataset.Name) $Month."
        }
        $finalBytes = [long](($finalObjects | Measure-Object -Property Size -Sum).Sum)
        if ($sourceBytes -ne $finalBytes) {
            throw "Byte-size verification failed for $($Dataset.Name) $Month."
        }
    }
    catch {
        $copyError = $_
        foreach ($key in $createdFinalKeys) {
            $null = Invoke-AwsCli -Arguments @(
                's3api', 'delete-object',
                '--bucket', $Bucket,
                '--key', $key,
                '--region', $Region
            )
        }
        throw $copyError
    }

    Write-Host "Exported $($finalObjects.Count) part(s) under s3://$Bucket/$finalRoot partitioned by $($Dataset.PartitionColumn)"
    Write-Host "Verified bytes: $finalBytes"

    if ($CleanupStaging) {
        foreach ($stageObject in $stageObjects) {
            $null = Invoke-AwsCli -Arguments @(
                's3api', 'delete-object',
                '--bucket', $Bucket,
                '--key', $stageObject.Key,
                '--region', $Region
            )
        }
        Write-Host "Removed only the verified temporary Parquet objects from s3://$Bucket/$stagePrefix"
    }
    else {
        Write-Host "Temporary UNLOAD files retained at s3://$Bucket/$stagePrefix"
    }
}

foreach ($month in $Months) {
    if ($month -notmatch '^20\d{2}-(0[1-9]|1[0-2])$') {
        throw "Month must use YYYY-MM format: $month"
    }
}

if ($Database -notmatch '^[A-Za-z0-9_]+$' -or
    $CleanTable -notmatch '^[A-Za-z0-9_]+$' -or
    $QuarantineTable -notmatch '^[A-Za-z0-9_]+$') {
    throw 'Database and table names may contain only letters, numbers, and underscores.'
}
if ($ExportRoot -notmatch '^sandbox/nhat-huy/[A-Za-z0-9_./=-]+$' -or
    $StagingRoot -notmatch '^sandbox/nhat-huy/[A-Za-z0-9_./=-]+$' -or
    $ExportRoot -match '(^|/)\.\.?(/|$)|//' -or
    $StagingRoot -match '(^|/)\.\.?(/|$)|//') {
    throw 'Export and staging roots must stay under sandbox/nhat-huy/.'
}
if ($Months.Count -eq 0) {
    throw 'At least one month must be provided.'
}
if (@($Months | Select-Object -Unique).Count -ne $Months.Count) {
    throw 'Months must not contain duplicates.'
}

if ($DryRun) {
    foreach ($month in $Months) {
        foreach ($dataset in $Datasets) {
            Export-TableMonth -Dataset $dataset -Month $month
        }
    }
    return
}

$env:AWS_STS_REGIONAL_ENDPOINTS = 'legacy'
$identity = $null
for ($attempt = 1; $attempt -le 3; $attempt++) {
    try {
        $identity = Invoke-AwsJson -Arguments @(
            'sts', 'get-caller-identity',
            '--region', $Region,
            '--output', 'json'
        )
        break
    }
    catch {
        if ($attempt -eq 3) {
            throw
        }

        Write-Warning "STS identity check failed on attempt $attempt; retrying."
        Start-Sleep -Seconds (2 * $attempt)
    }
}

if ($identity.Account -ne $ExpectedAccountId) {
    throw "AWS account mismatch. Expected $ExpectedAccountId, got $($identity.Account)."
}

foreach ($month in $Months) {
    foreach ($dataset in $Datasets) {
        Export-TableMonth -Dataset $dataset -Month $month
    }
}
