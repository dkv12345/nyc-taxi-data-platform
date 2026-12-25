{{ config(
    materialized='view',
    alias='nhat_huy__bronze_yellow_trips'
) }}

SELECT
    CAST(vendorid AS integer) AS vendor_id,
    CAST(tpep_pickup_datetime AS timestamp) AS pickup_datetime,
    CAST(tpep_dropoff_datetime AS timestamp) AS dropoff_datetime,
    CAST(passenger_count AS bigint) AS passenger_count,
    CAST(trip_distance AS double) AS trip_distance_mile,
    CAST(ratecodeid AS bigint) AS rate_code_id,
    CAST(store_and_fwd_flag AS varchar) AS store_and_fwd_flag,
    CAST(pulocationid AS integer) AS pu_location_id,
    CAST(dolocationid AS integer) AS do_location_id,
    CAST(payment_type AS bigint) AS payment_type,
    CAST(fare_amount AS double) AS fare_amount,
    CAST(extra AS double) AS extra,
    CAST(mta_tax AS double) AS mta_tax,
    CAST(tip_amount AS double) AS tip_amount,
    CAST(tolls_amount AS double) AS tolls_amount,
    CAST(improvement_surcharge AS double) AS improvement_surcharge,
    CAST(total_amount AS double) AS total_amount,
    CAST(congestion_surcharge AS double) AS congestion_surcharge,
    CAST(airport_fee AS double) AS airport_fee,
    CAST(cbd_congestion_fee AS double) AS cbd_congestion_fee,
    regexp_extract("$path", '[^/]+$') AS source_file,
    regexp_extract("$path", 'yellow_tripdata_([0-9]{4}-[0-9]{2})', 1) AS source_file_month
FROM {{ source('raw', 'yellow_taxi_raw') }}