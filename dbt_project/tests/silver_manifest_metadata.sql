select *
from (
    select source_checksum, zone_lookup_checksum, schema_version
    from {{ ref('silver_trips') }}

    union all

    select source_checksum, zone_lookup_checksum, schema_version
    from {{ ref('silver_trips_quarantine') }}
) as manifest_metadata
where
    not regexp_like(source_checksum, '^[A-Fa-f0-9]{64}$')
    or not regexp_like(zone_lookup_checksum, '^[A-Fa-f0-9]{64}$')
    or schema_version is null
