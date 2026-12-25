[CmdletBinding()]
param(
    [string[]]$Months = @('2025-03', '2025-04', '2025-05'),
    [string]$ExpectedAccountId = '539524425313',
    [string]$Database = 'nyc_taxi_sandbox',
    [string]$BackupPrefix = 'sandbox/nhat-huy/artifacts/relocation-backup/20261224T0127',
    [string]$ExportRoot = 'sandbox/nhat-huy/silver/exports/recovered',
    [string]$StagingRoot = 'sandbox/nhat-huy/artifacts/silver-recovery-staging',
    [switch]$Apply,
    [switch]$Export,
    [switch]$CleanupStaging
)

$ErrorActionPreference = 'Stop'

$Bucket = 'nyc-taxi-data-platform-central-2026'
$Region = 'ap-southeast-1'
$Catalog = 'AwsDataCatalog'
$WorkGroup = 'phase3_dev'
$AthenaOutput = "s3://$Bucket/sandbox/nhat-huy/artifacts/athena-results/"
$RecoveredCleanTable = 'nhat_huy__silver_trips_recovery'
$RecoveredQuarantineTable = 'nhat_huy__silver_trips_quarantine_recovery'
$DatasetSpecs = @(
    [pscustomobject]@{
        Name = 'silver_trips'
        BackupFolder = 'nhat_huy__silver_trips'
        SourceTable = 'nhat_huy__silver_trips'
        RecoveredTable = $RecoveredCleanTable
        PartitionColumn = 'pickup_date'
    },
    [pscustomobject]@{
        Name = 'silver_trips_quarantine'
        BackupFolder = 'nhat_huy__silver_trips_quarantine'
        SourceTable = 'nhat_huy__silver_trips_quarantine'
        RecoveredTable = $RecoveredQuarantineTable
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

function Get-GlueTableNames {
    $output = Invoke-AwsCli -Arguments @(
        'glue', 'get-tables',
        '--database-name', $Database,
        '--region', $Region,
        '--query', 'TableList[].Name',
        '--output', 'text'
    )

    $text = ([string]($output -join ' ')).Trim()
    if ([string]::IsNullOrWhiteSpace($text)) {
        return @()
    }

    return @($text -split '\s+' | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
}

function Get-CurrentIdentity {
    $env:AWS_STS_REGIONAL_ENDPOINTS = 'legacy'
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        try {
            return Invoke-AwsJson -Arguments @(
                'sts', 'get-caller-identity',
                '--region', $Region,
                '--output', 'json'
            )
        }
        catch {
            if ($attempt -eq 3) {
                throw
            }

            Write-Warning "STS identity check failed on attempt $attempt; retrying."
            Start-Sleep -Seconds (2 * $attempt)
        }
    }
}

function Get-RecoveryPlan {
    param(
        [Parameter(Mandatory)]
        [pscustomobject]$Dataset
    )

    $datasetPrefix = "$BackupPrefix/$($Dataset.BackupFolder)/"
    $datasetObjects = @(Get-S3Objects -Prefix $datasetPrefix)
    if ($datasetObjects.Count -eq 0) {
        throw "Backup dataset prefix is empty or missing: s3://$Bucket/$datasetPrefix"
    }

    $tableFolders = @(
        $datasetObjects |
            ForEach-Object {
                $_.Key.Substring($datasetPrefix.Length).Split('/')[0]
            } |
            Where-Object { -not [string]::IsNullOrWhiteSpace($_) } |
            Sort-Object -Unique
    )
    if ($tableFolders.Count -ne 1 -or $tableFolders[0] -notmatch '^[0-9a-fA-F-]{36}$') {
        throw "Expected one UUID folder in s3://$Bucket/$datasetPrefix."
    }

    $sourcePrefix = "$datasetPrefix$($tableFolders[0])/"
    $tableObjects = @(
        $datasetObjects |
            Where-Object { $_.Key.StartsWith($sourcePrefix, [StringComparison]::Ordinal) }
    )
    $metadataPrefix = "${sourcePrefix}metadata/"
    $metadataVersions = @()
    foreach ($object in $tableObjects) {
        if (-not $object.Key.StartsWith($metadataPrefix, [StringComparison]::Ordinal)) {
            continue
        }

        $leaf = $object.Key.Substring($metadataPrefix.Length)
        if ($leaf -match '^(?<version>\d+)-.+\.metadata\.json$') {
            $metadataVersions += [pscustomobject]@{
                Version = [int]$Matches.version
                Key = $object.Key
                Leaf = $leaf
            }
        }
    }
    $metadataVersions = @($metadataVersions | Sort-Object Version)
    if ($metadataVersions.Count -lt 2) {
        throw "Expected at least two Iceberg metadata JSON versions in s3://$Bucket/$metadataPrefix."
    }

    $latest = $metadataVersions[-1]
    $previous = $metadataVersions[-2]
    $metadataRaw = Invoke-AwsCli -Arguments @(
        's3', 'cp',
        "s3://$Bucket/$($latest.Key)", '-',
        '--only-show-errors',
        '--region', $Region
    )
    $metadata = ConvertFrom-Json -InputObject ($metadataRaw -join [Environment]::NewLine)
    $location = ([string]$metadata.location).TrimEnd('/')
    if ($location -notmatch "^s3://$([regex]::Escape($Bucket))/(?<prefix>.+)$") {
        throw "Unexpected Iceberg table location in $($latest.Key): $location"
    }

    $targetPrefix = $Matches.prefix.TrimEnd('/')
    if (-not $targetPrefix.StartsWith('sandbox/nhat-huy/', [StringComparison]::Ordinal) -or
        $targetPrefix -match '^sandbox/nhat-huy/silver/(silver_trips|quarantine/silver_trips_quarantine)(/|$)') {
        throw "Recovery target must be an isolated sandbox/nhat-huy/ prefix, not a canonical table: $location"
    }

    $snapshotManifestUris = @(
        $metadata.snapshots |
            ForEach-Object { [string]$_.'manifest-list' } |
            Where-Object { -not [string]::IsNullOrWhiteSpace($_) } |
            Sort-Object -Unique
    )
    if ($snapshotManifestUris.Count -eq 0) {
        throw "Latest Iceberg metadata has no manifest-list references: $($latest.Key)"
    }

    foreach ($manifestUri in $snapshotManifestUris) {
        $expectedManifestPrefix = "$location/metadata/"
        if (-not $manifestUri.StartsWith($expectedManifestPrefix, [StringComparison]::Ordinal)) {
            throw "Manifest-list path is outside the Iceberg table metadata directory: $manifestUri"
        }

        $manifestLeaf = $manifestUri.Substring($manifestUri.LastIndexOf('/') + 1)
        $backupManifestKey = "${metadataPrefix}${manifestLeaf}"
        if (-not ($tableObjects | Where-Object { $_.Key -eq $backupManifestKey })) {
            throw "Backup is missing referenced manifest-list object: s3://$Bucket/$backupManifestKey"
        }
    }

    $dataPrefix = "${sourcePrefix}data/"
    $parquetObjects = @(
        $tableObjects |
            Where-Object {
                $_.Key.StartsWith($dataPrefix, [StringComparison]::Ordinal) -and
                $_.Key.EndsWith('.parquet', [StringComparison]::OrdinalIgnoreCase)
            }
    )
    if ($parquetObjects.Count -eq 0) {
        throw "No Parquet data objects found under s3://$Bucket/$dataPrefix"
    }

    if ($Months.Count -eq 0) {
        throw 'At least one month must be provided.'
    }
    foreach ($month in $Months) {
        $monthFiles = @(
            $parquetObjects |
                Where-Object {
                    $_.Key -match "(?:source_file_month|pickup_date)=$([regex]::Escape($month))(?:-|/)"
                }
        )
        if ($monthFiles.Count -eq 0) {
            throw "Backup has no Parquet files for $month in dataset $($Dataset.Name)."
        }
    }

    $destinationObjects = @(Get-S3Objects -Prefix "$targetPrefix/")
    if ($destinationObjects.Count -gt 0) {
        throw "Recovery destination is not empty; refusing to overwrite: s3://$Bucket/$targetPrefix/"
    }

    return [pscustomobject]@{
        Dataset = $Dataset
        BackupObjects = $tableObjects
        SourcePrefix = $sourcePrefix
        TargetPrefix = $targetPrefix
        TargetUri = "s3://$Bucket/$targetPrefix"
        LatestMetadataLeaf = $latest.Leaf
        PreviousMetadataLeaf = $previous.Leaf
        LatestMetadataUri = "s3://$Bucket/$targetPrefix/metadata/$($latest.Leaf)"
        PreviousMetadataUri = "s3://$Bucket/$targetPrefix/metadata/$($previous.Leaf)"
        ParquetCount = $parquetObjects.Count
        ManifestListCount = $snapshotManifestUris.Count
    }
}

function Copy-RecoveryDataset {
    param(
        [Parameter(Mandatory)]
        [pscustomobject]$Plan
    )

    Write-Host "Copying $($Plan.Dataset.Name): s3://$Bucket/$($Plan.SourcePrefix) -> $($Plan.TargetUri)/"
    $null = Invoke-AwsCli -Arguments @(
        's3', 'cp',
        "s3://$Bucket/$($Plan.SourcePrefix)",
        "$($Plan.TargetUri)/",
        '--recursive',
        '--copy-props', 'none',
        '--only-show-errors',
        '--region', $Region
    )

    $destinationPrefix = "$($Plan.TargetPrefix)/"
    $destinationObjects = @(Get-S3Objects -Prefix $destinationPrefix)
    $sourceObjects = @($Plan.BackupObjects)
    if ($destinationObjects.Count -ne $sourceObjects.Count) {
        throw "Copy verification failed for $($Plan.Dataset.Name): expected $($sourceObjects.Count) objects, found $($destinationObjects.Count). The isolated destination was left intact for inspection."
    }

    $destinationByRelativeKey = @{}
    foreach ($object in $destinationObjects) {
        $relativeKey = $object.Key.Substring($destinationPrefix.Length)
        $destinationByRelativeKey[$relativeKey] = [long]$object.Size
    }

    foreach ($object in $sourceObjects) {
        $relativeKey = $object.Key.Substring($Plan.SourcePrefix.Length)
        if (-not $destinationByRelativeKey.ContainsKey($relativeKey) -or
            $destinationByRelativeKey[$relativeKey] -ne [long]$object.Size) {
            throw "Copy verification failed for $($Plan.Dataset.Name), relative key '$relativeKey'. The isolated destination was left intact for inspection."
        }
    }

    Write-Host "Verified $($destinationObjects.Count) copied objects; sizes match the backup."
}

function Register-RecoveredGlueTable {
    param(
        [Parameter(Mandatory)]
        [pscustomobject]$Plan
    )

    $sourceTableResponse = Invoke-AwsJson -Arguments @(
        'glue', 'get-table',
        '--database-name', $Database,
        '--name', $Plan.Dataset.SourceTable,
        '--region', $Region,
        '--output', 'json'
    )
    $sourceTable = $sourceTableResponse.Table
    if ($null -eq $sourceTable.StorageDescriptor) {
        throw "Source Glue table has no storage descriptor: $($Plan.Dataset.SourceTable)"
    }

    $storageDescriptor = ConvertFrom-Json -InputObject (
        ConvertTo-Json -InputObject $sourceTable.StorageDescriptor -Depth 100
    )
    $storageDescriptor.Location = "$($Plan.TargetUri)/"

    $parameters = @{}
    if ($null -ne $sourceTable.Parameters) {
        foreach ($property in $sourceTable.Parameters.PSObject.Properties) {
            $parameters[$property.Name] = [string]$property.Value
        }
    }
    $parameters['metadata_location'] = $Plan.LatestMetadataUri
    $parameters['previous_metadata_location'] = $Plan.PreviousMetadataUri
    $parameters['table_type'] = 'ICEBERG'

    $partitionKeys = @()
    if ($null -ne $sourceTable.PartitionKeys) {
        $partitionKeys = @($sourceTable.PartitionKeys)
    }

    $tableInput = @{
        Name = $Plan.Dataset.RecoveredTable
        Description = "Isolated Iceberg recovery copy from $BackupPrefix; canonical Silver tables are unchanged."
        StorageDescriptor = $storageDescriptor
        PartitionKeys = $partitionKeys
        TableType = $sourceTable.TableType
        Parameters = $parameters
    }
    if (-not [string]::IsNullOrWhiteSpace([string]$sourceTable.Owner)) {
        $tableInput.Owner = $sourceTable.Owner
    }
    if ($null -ne $sourceTable.Retention) {
        $tableInput.Retention = $sourceTable.Retention
    }

    $json = ConvertTo-Json -InputObject $tableInput -Depth 100
    $tempPath = Join-Path ([System.IO.Path]::GetTempPath()) (
        'glue-recovery-{0}.json' -f ([guid]::NewGuid().ToString('N'))
    )
    try {
        $utf8NoBom = New-Object System.Text.UTF8Encoding -ArgumentList $false
        [System.IO.File]::WriteAllText(
            $tempPath,
            $json,
            $utf8NoBom
        )
        $fileUri = 'file:///' + ($tempPath -replace '\\', '/')
        $null = Invoke-AwsCli -Arguments @(
            'glue', 'create-table',
            '--database-name', $Database,
            '--table-input', $fileUri,
            '--region', $Region
        )
    }
    finally {
        if (Test-Path -LiteralPath $tempPath) {
            Remove-Item -LiteralPath $tempPath -Force
        }
    }

    Write-Host "Registered isolated Glue table: $Database.$($Plan.Dataset.RecoveredTable)"
}

foreach ($month in $Months) {
    if ($month -notmatch '^20\d{2}-(0[1-9]|1[0-2])$') {
        throw "Month must use YYYY-MM format: $month"
    }
}
if (@($Months | Select-Object -Unique).Count -ne $Months.Count) {
    throw 'Months must not contain duplicates.'
}
if ($Export -and -not $Apply) {
    throw '-Export requires -Apply; both options are required before any recovery writes.'
}
if ($Database -notmatch '^[A-Za-z0-9_]+$' -or
    $BackupPrefix -notmatch '^sandbox/nhat-huy/[A-Za-z0-9_./=-]+$' -or
    $ExportRoot -notmatch '^sandbox/nhat-huy/[A-Za-z0-9_./=-]+$' -or
    $StagingRoot -notmatch '^sandbox/nhat-huy/[A-Za-z0-9_./=-]+$') {
    throw 'Database and S3 prefixes must stay within the expected sandbox naming scheme.'
}
foreach ($prefix in @($BackupPrefix, $ExportRoot, $StagingRoot)) {
    if ($prefix -match '(^|/)\.\.?(/|$)' -or $prefix -match '//') {
        throw "Invalid S3 prefix: $prefix"
    }
}

$identity = Get-CurrentIdentity
if ($identity.Account -ne $ExpectedAccountId) {
    throw "AWS account mismatch. Expected $ExpectedAccountId, got $($identity.Account)."
}

$plans = @(
    foreach ($dataset in $DatasetSpecs) {
        Get-RecoveryPlan -Dataset $dataset
    }
)

$tableNames = @(Get-GlueTableNames)
foreach ($plan in $plans) {
    if ($plan.Dataset.RecoveredTable -in $tableNames) {
        throw "Recovery Glue table already exists; refusing to replace it: $Database.$($plan.Dataset.RecoveredTable)"
    }
}

if ($Export) {
    foreach ($month in $Months) {
        foreach ($dataset in $DatasetSpecs) {
            $exportPrefix = "$ExportRoot/$($dataset.Name)/data/source_file_month=$month/"
            if (@(Get-S3Objects -Prefix $exportPrefix).Count -gt 0) {
                throw "Export destination is not empty; refusing to overwrite: s3://$Bucket/$exportPrefix"
            }
        }
    }
}

Write-Host "AWS account: $($identity.Account)"
Write-Host "Database: $Database"
Write-Host "Backup: s3://$Bucket/$BackupPrefix/"
Write-Host "Export root: s3://$Bucket/$ExportRoot/"
foreach ($plan in $plans) {
    Write-Host (
        '{0}: {1} backup objects, {2} Parquet files, {3} snapshot manifest-list(s)' -f
        $plan.Dataset.Name, $plan.BackupObjects.Count, $plan.ParquetCount, $plan.ManifestListCount
    )
    Write-Host "  Recovery location: $($plan.TargetUri)/"
    Write-Host "  Recovered Glue table: $Database.$($plan.Dataset.RecoveredTable)"
}

if (-not $Apply) {
    Write-Host 'Read-only preflight completed; no S3, Glue, or Athena writes were made.'
    Write-Host 'After reviewing the plan, pass -Apply -Export to copy, register, and export the isolated recovery.'
    return
}

foreach ($plan in $plans) {
    Copy-RecoveryDataset -Plan $plan
}
foreach ($plan in $plans) {
    Register-RecoveredGlueTable -Plan $plan
}

if ($Export) {
    $exportScript = Join-Path $PSScriptRoot 'export_silver_monthly.ps1'
    if (-not (Test-Path -LiteralPath $exportScript)) {
        throw "Missing export script: $exportScript"
    }

    $exportArguments = @{
        Months = $Months
        ExpectedAccountId = $ExpectedAccountId
        Database = $Database
        CleanTable = $RecoveredCleanTable
        QuarantineTable = $RecoveredQuarantineTable
        ExportRoot = $ExportRoot
        StagingRoot = $StagingRoot
        CleanupStaging = $CleanupStaging
    }
    & $exportScript @exportArguments
    if ($LASTEXITCODE -and $LASTEXITCODE -ne 0) {
        throw "Monthly export script failed with exit code $LASTEXITCODE."
    }
}
