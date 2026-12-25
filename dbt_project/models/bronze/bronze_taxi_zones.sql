{{ config(
    materialized='view',
    alias='nhat_huy__bronze_taxi_zones'
) }}

SELECT
    CAST(locationid AS integer) AS location_id,
    CAST(borough AS varchar) AS borough,
    CAST(zone AS varchar) AS zone,
    CAST(service_zone AS varchar) AS service_zone,
    regexp_extract("$path", '[^/]+$') AS source_file
FROM {{ source('raw', 'taxi_zone_lookup') }}