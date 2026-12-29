{{ config(
    materialized='view',
    alias='nhat_huy__int_trips_dq'
) }}

{% set source_month = var('source_month', none) %}
{% set batch_start = var('batch_start', none) %}
{% set batch_end = var('batch_end', none) %}
{% set include_unassigned_records = var('include_unassigned_records', false) | as_bool %}

with base as (
    select
        trips.*,
        pu.location_id as pu_lookup_location_id,
        do.location_id as do_lookup_location_id,
        case
            when trips.trip_distance_mile is not null
                then trips.trip_distance_mile * 1.609344
        end as trip_distance_km,
        case
            when trips.pickup_datetime is not null
             and trips.dropoff_datetime is not null
                then date_diff(
                    'millisecond',
                    trips.pickup_datetime,
                    trips.dropoff_datetime
                ) / 60000.0
        end as trip_duration_min,
        case
            when trips.pu_location_id = 264 then 'UNKNOWN'
            when trips.pu_location_id = 265 then 'OUTSIDE_NYC'
        end as pickup_special_zone_type,
        case
            when trips.do_location_id = 264 then 'UNKNOWN'
            when trips.do_location_id = 265 then 'OUTSIDE_NYC'
        end as dropoff_special_zone_type
    from {{ ref('bronze_yellow_trips') }} as trips
    left join {{ ref('bronze_taxi_zones') }} as pu
        on trips.pu_location_id = pu.location_id
    left join {{ ref('bronze_taxi_zones') }} as do
        on trips.do_location_id = do.location_id
    {% if source_month is not none %}
    where regexp_extract(
        trips.source_file,
        'yellow_tripdata_([0-9]{4}-[0-9]{2})',
        1
    ) = '{{ source_month }}'
    {% endif %}
    {% if batch_start is not none and batch_end is not none %}
        {% if source_month is none %}where{% else %}and{% endif %}
        (
            (
                trips.pickup_datetime >= cast('{{ batch_start }}' as timestamp)
                and trips.pickup_datetime < cast('{{ batch_end }}' as timestamp)
            )
            {% if include_unassigned_records %}
                or trips.pickup_datetime is null
                or date_format(trips.pickup_datetime, '%Y-%m')
                    <> '{{ source_month }}'
            {% endif %}
        )
    {% endif %}
),
with_speed as (
    select
        *,
        case
            when trip_duration_min > 0
             and trip_distance_km is not null
                then trip_distance_km * 60.0 / trip_duration_min
        end as trip_speed_kmh,
        nullif(
            array_join(
                array_distinct(
                    filter(
                        array[
                            pickup_special_zone_type,
                            dropoff_special_zone_type
                        ],
                        zone_type -> zone_type is not null
                    )
                ),
                ','
            ),
            ''
        ) as special_zone_type
    from base
),
with_trip_key as (
    select
        *,
        to_hex(
            sha256(
                to_utf8(
                    concat(
                        coalesce(
                            date_format(
                                pickup_datetime,
                                '%Y-%m-%d %H:%i:%s'
                            ),
                            ''
                        ),
                        '|',
                        coalesce(
                            date_format(
                                dropoff_datetime,
                                '%Y-%m-%d %H:%i:%s'
                            ),
                            ''
                        ),
                        '|',
                        coalesce(cast(pu_location_id as varchar), ''),
                        '|',
                        coalesce(cast(do_location_id as varchar), ''),
                        '|',
                        coalesce(
                            cast(
                                cast(round(trip_distance_mile, 3) as decimal(12, 3))
                                as varchar
                            ),
                            ''
                        ),
                        '|',
                        coalesce(
                            cast(
                                cast(round(fare_amount, 2) as decimal(10, 2))
                                as varchar
                            ),
                            ''
                        )
                    )
                )
            )
        ) as dup_signature,
        to_hex(
            sha256(
                to_utf8(
                    concat_ws(
                        '|',
                        coalesce(source_file, ''),
                        coalesce(cast(vendor_id as varchar), ''),
                        coalesce(date_format(pickup_datetime, '%Y-%m-%d %H:%i:%s.%f'), ''),
                        coalesce(date_format(dropoff_datetime, '%Y-%m-%d %H:%i:%s.%f'), ''),
                        coalesce(cast(passenger_count as varchar), ''),
                        coalesce(cast(trip_distance_mile as varchar), ''),
                        coalesce(cast(rate_code_id as varchar), ''),
                        coalesce(store_and_fwd_flag, ''),
                        coalesce(cast(pu_location_id as varchar), ''),
                        coalesce(cast(do_location_id as varchar), ''),
                        coalesce(cast(payment_type as varchar), ''),
                        coalesce(cast(fare_amount as varchar), ''),
                        coalesce(cast(extra as varchar), ''),
                        coalesce(cast(mta_tax as varchar), ''),
                        coalesce(cast(tip_amount as varchar), ''),
                        coalesce(cast(tolls_amount as varchar), ''),
                        coalesce(cast(improvement_surcharge as varchar), ''),
                        coalesce(cast(total_amount as varchar), ''),
                        coalesce(cast(congestion_surcharge as varchar), ''),
                        coalesce(cast(airport_fee as varchar), ''),
                        coalesce(cast(cbd_congestion_fee as varchar), '')
                    )
                )
            )
        ) as raw_row_hash
    from with_speed
),
ranked_trips as (
    select
        *,
        count(*) over (partition by dup_signature) as dup_group_count,
        row_number() over (
            partition by raw_row_hash
            order by source_file
        ) as raw_row_occurrence,
        to_hex(
            sha256(
                to_utf8(
                    concat(
                        raw_row_hash,
                        '|',
                        cast(
                            row_number() over (
                                partition by raw_row_hash
                                order by source_file
                            ) as varchar
                        )
                    )
                )
            )
        ) as trip_id,
        1 as trip_id_rank
    from with_trip_key
),
flags as (
    select
        *,
        dup_group_count > 1 as is_suspected_dup,
        dup_group_count > 1 as is_duplicate_candidate,
        pickup_datetime is null as is_pickup_null,
        dropoff_datetime is null as is_dropoff_null,
        trip_distance_mile is null as is_distance_null,
        pickup_datetime is not null
            and (
                pickup_datetime < cast(
                    '{{ var("dq_global_scope_start") }}' as timestamp
                )
                or pickup_datetime >= cast(
                    '{{ var("dq_global_scope_end") }}' as timestamp
                )
            ) as is_scope_out,
        pickup_datetime is not null
            and not (
                pickup_datetime < cast(
                    '{{ var("dq_global_scope_start") }}' as timestamp
                )
                or pickup_datetime >= cast(
                    '{{ var("dq_global_scope_end") }}' as timestamp
                )
            ) as is_in_scope,
        pickup_datetime is null
            or not (
                pickup_datetime < cast(
                    '{{ var("dq_global_scope_start") }}' as timestamp
                )
                or pickup_datetime >= cast(
                    '{{ var("dq_global_scope_end") }}' as timestamp
                )
            ) as is_dq_evaluation_row,
        pickup_datetime is not null
            and (
                source_file_month is null
                or date_format(pickup_datetime, '%Y-%m') <> source_file_month
            ) as is_source_month_mismatch,
        not (
            pickup_datetime is not null
            and (
                source_file_month is null
                or date_format(pickup_datetime, '%Y-%m') <> source_file_month
            )
        ) as is_source_month_valid,
        dropoff_datetime is null
            or (
                pickup_datetime is not null
                and dropoff_datetime <= pickup_datetime
            ) as is_time_invalid,
        trip_distance_mile is null
            or trip_distance_mile <= 0 as is_distance_invalid,
        pu_location_id is null
            or do_location_id is null as is_location_null,
        (
            pu_location_id is not null
            and pu_location_id not in (264, 265)
            and pu_lookup_location_id is null
        )
        or (
            do_location_id is not null
            and do_location_id not in (264, 265)
            and do_lookup_location_id is null
        ) as is_location_unmatched
    from ranked_trips
),
core_gate_flags as (
    select
        *,
        (is_location_null or is_location_unmatched) as is_location_invalid,
        (
            is_pickup_null
            or is_dropoff_null
            or is_distance_null
            or is_location_null
            or is_location_unmatched
        ) as is_core_null_fk_bad
    from flags
),
with_reasons as (
    select
        *,
        filter(
            array[
                case
                    when is_pickup_null or is_scope_out then 'DQ-SCP-01'
                end,
                case
                    when is_dq_evaluation_row
                     and not is_pickup_null
                     and is_source_month_mismatch
                        then 'DQ-SCP-02'
                end,
                case
                    when is_dq_evaluation_row and is_time_invalid
                        then 'DQ-TIME-01'
                end,
                case
                    when is_dq_evaluation_row and is_distance_invalid
                        then 'DQ-DIST-01'
                end,
                case
                    when is_dq_evaluation_row
                     and (is_location_null or is_location_unmatched)
                        then 'DQ-LOC-01'
                end
            ],
            rule_id -> rule_id is not null
        ) as dq_rule_ids,
        filter(
            array[
                case when is_pickup_null then 'PICKUP_NULL' end,
                case when is_scope_out then 'SCOPE_OUT' end,
                case
                    when is_dq_evaluation_row
                     and not is_pickup_null
                     and is_source_month_mismatch
                        then 'SOURCE_MONTH_MISMATCH'
                end,
                case
                    when is_dq_evaluation_row
                     and dropoff_datetime is null
                        then 'DROPOFF_NULL'
                end,
                case
                    when is_dq_evaluation_row
                     and pickup_datetime is not null
                     and dropoff_datetime is not null
                     and dropoff_datetime <= pickup_datetime
                        then 'DUR_LE_0'
                end,
                case
                    when is_dq_evaluation_row
                     and trip_distance_mile is null
                        then 'DIST_NULL'
                end,
                case
                    when is_dq_evaluation_row
                     and trip_distance_mile is not null
                     and trip_distance_mile <= 0
                        then 'DIST_LE_0'
                end,
                case
                    when is_dq_evaluation_row and is_location_null
                        then 'LOC_NULL'
                end,
                case
                    when is_dq_evaluation_row and is_location_unmatched
                        then 'LOC_UNMATCHED'
                end
            ],
            reason_code -> reason_code is not null
        ) as dq_quarantine_reason_codes,
        case
            when is_pickup_null then 'PICKUP_NULL'
            when is_scope_out then 'SCOPE_OUT'
            when is_dq_evaluation_row
             and not is_pickup_null
             and is_source_month_mismatch
                then 'SOURCE_MONTH_MISMATCH'
            when is_dq_evaluation_row
             and dropoff_datetime is null
                then 'DROPOFF_NULL'
            when is_dq_evaluation_row
             and pickup_datetime is not null
             and dropoff_datetime is not null
             and dropoff_datetime <= pickup_datetime
                then 'DUR_LE_0'
            when is_dq_evaluation_row
             and trip_distance_mile is null
                then 'DIST_NULL'
            when is_dq_evaluation_row
             and trip_distance_mile is not null
             and trip_distance_mile <= 0
                then 'DIST_LE_0'
            when is_dq_evaluation_row and is_location_null
                then 'LOC_NULL'
            when is_dq_evaluation_row and is_location_unmatched
                then 'LOC_UNMATCHED'
        end as dq_primary_reason
    from core_gate_flags
),
with_status as (
    select
        *,
        case
            when is_scope_out then 'SCOPE_EXCLUDED'
            when cardinality(dq_rule_ids) > 0 then 'QUARANTINE'
            else 'CORE_CLEAN'
        end as dq_status,
        cardinality(dq_rule_ids) as dq_rule_count,
        '{{ var("dq_rule_version") }}' as dq_rule_version
    from with_reasons
),
domain_flags as (
    select
        *,
        dq_status = 'CORE_CLEAN' as is_common_clean,
        dq_status = 'QUARANTINE' as is_quarantined,
        dq_status = 'SCOPE_EXCLUDED' as is_scope_excluded,
        coalesce(
            pu_location_id in (264, 265)
            or do_location_id in (264, 265),
            false
        ) as is_special_zone,
        coalesce(pu_location_id in (264, 265), false)
            as is_special_pickup_zone,
        coalesce(do_location_id in (264, 265), false)
            as is_special_dropoff_zone,
        coalesce(passenger_count = 0, false) as is_zero_passenger,
        coalesce(passenger_count in (7, 8, 9), false) as is_rare_passenger,
        coalesce(passenger_count = 0 or passenger_count in (7, 8, 9), false)
            as is_passenger_anomaly,
        (
            passenger_count is null
            and rate_code_id is null
            and store_and_fwd_flag is null
            and congestion_surcharge is null
            and airport_fee is null
        ) as is_flex_fare_null,
        (
            passenger_count is null
            and rate_code_id is null
            and store_and_fwd_flag is null
            and congestion_surcharge is null
            and airport_fee is null
        ) as is_five_null_columns,
        coalesce(
            pickup_datetime >= timestamp '2025-03-09 00:00:00'
            and pickup_datetime < timestamp '2025-03-09 02:00:00'
            and dropoff_datetime >= timestamp '2025-03-09 03:00:00',
            false
        ) as is_dst_window,
        coalesce(rate_code_id = 99, false) as is_ratecode_unknown,
        coalesce(payment_type in (0, 1, 2), false)
            as is_financial_payment_eligible,
        coalesce(
            fare_amount < 0
            or extra < 0
            or mta_tax < 0
            or tip_amount < 0
            or tolls_amount < 0
            or improvement_surcharge < 0
            or congestion_surcharge < 0
            or airport_fee < 0
            or cbd_congestion_fee < 0
            or total_amount < 0,
            false
        ) as has_negative_amount,
        coalesce(
            fare_amount > 1000 or total_amount > 1000,
            false
        ) as is_high_amount,
        coalesce(trip_distance_km > 160, false) as is_distance_outlier,
        coalesce(trip_duration_min > 1440, false) as is_duration_outlier,
        coalesce(trip_speed_kmh > 160, false) as is_speed_outlier,
        (
            dq_status = 'CORE_CLEAN'
            and not is_distance_invalid
            and trip_distance_km is not null
            and not coalesce(trip_distance_km > 160, false)
        ) as is_distance_valid,
        (
            dq_status = 'CORE_CLEAN'
            and not is_time_invalid
            and trip_duration_min is not null
            and not coalesce(trip_duration_min > 1440, false)
        ) as is_duration_valid,
        (
            dq_status = 'CORE_CLEAN'
            and not is_distance_invalid
            and not is_time_invalid
            and trip_speed_kmh is not null
            and not coalesce(trip_speed_kmh > 160, false)
        ) as is_speed_valid,
        cast(pickup_datetime as date) as pickup_date_local,
        hour(pickup_datetime) as pickup_hour_local,
        coalesce(
            dq_status = 'CORE_CLEAN'
            and coalesce(payment_type in (0, 1, 2), false)
            and not coalesce(
                fare_amount < 0
                or extra < 0
                or mta_tax < 0
                or tip_amount < 0
                or tolls_amount < 0
                or improvement_surcharge < 0
                or congestion_surcharge < 0
                or airport_fee < 0
                or cbd_congestion_fee < 0
                or total_amount < 0,
                false
            )
            and fare_amount is not null
            and fare_amount >= 0,
            false
        ) as is_fare_eligible
    from with_status
),
eligibility as (
    select
        *,
        coalesce(
            is_fare_eligible
            and total_amount is not null
            and total_amount >= 0,
            false
        ) as is_revenue_eligible,
        coalesce(
            is_fare_eligible
            and total_amount is not null
            and total_amount >= 0
            and tip_amount is not null
            and tip_amount >= 0,
            false
        ) as is_tip_eligible,
        (
            fare_amount is null
            or extra is null
            or mta_tax is null
            or tip_amount is null
            or tolls_amount is null
            or improvement_surcharge is null
            or congestion_surcharge is null
            or airport_fee is null
            or cbd_congestion_fee is null
            or total_amount is null
        ) as is_recon_missing
    from domain_flags
),
final_flags as (
    select
        *,
        coalesce(
            is_tip_eligible and payment_type = 1,
            false
        ) as is_card_tip_eligible,
        coalesce(
            is_tip_eligible
            and payment_type = 1
            and extra is not null
            and (fare_amount + extra) > 0,
            false
        ) as is_card_tip_rate_eligible,
        (
            not is_recon_missing
            and abs(
                (
                    fare_amount
                    + extra
                    + mta_tax
                    + tip_amount
                    + tolls_amount
                    + improvement_surcharge
                    + congestion_surcharge
                    + airport_fee
                    + cbd_congestion_fee
                ) - total_amount
            ) <= 0.01
        ) as is_reconciled,
        (
            not is_recon_missing
            and abs(
                (
                    fare_amount
                    + extra
                    + mta_tax
                    + tip_amount
                    + tolls_amount
                    + improvement_surcharge
                    + congestion_surcharge
                    + airport_fee
                    + cbd_congestion_fee
                ) - total_amount
            ) > 0.01
        ) as is_recon_mismatch,
        coalesce(
            is_common_clean
            and not is_distance_outlier
            and not is_duration_outlier
            and not is_speed_outlier,
            false
        ) as is_performance_eligible,
        filter(
            array[
                case when is_flex_fare_null then 'DQ-NULL-01' end,
                case when is_suspected_dup then 'DQ-DUP-01' end,
                case when is_dst_window then 'DQ-DST-01' end,
                case when is_special_zone then 'DQ-LOC-02' end,
                case when is_ratecode_unknown then 'DQ-DOM-01' end,
                case when not is_financial_payment_eligible then 'DQ-PAY-01' end,
                case when has_negative_amount then 'DQ-AMT-01' end,
                case when is_high_amount then 'DQ-AMT-02' end,
                case when is_recon_missing or (
                    not is_recon_missing
                    and abs(
                        (
                            fare_amount + extra + mta_tax + tip_amount
                            + tolls_amount + improvement_surcharge
                            + congestion_surcharge + airport_fee
                            + cbd_congestion_fee
                        ) - total_amount
                    ) > 0.01
                ) then 'DQ-AMT-03' end,
                case when is_distance_outlier then 'DQ-DIST-02' end,
                case when is_duration_outlier then 'DQ-TIME-02' end,
                case when is_speed_outlier then 'DQ-SPD-01' end,
                case when is_passenger_anomaly then 'DQ-PAX-01' end
            ],
            rule_id -> rule_id is not null
        ) as dq_flag_rule_ids,
        filter(
            array[
                case when is_flex_fare_null then 'FLEX_FARE_NULL' end,
                case when is_suspected_dup then 'SUSPECTED_DUP' end,
                case when is_dst_window then 'DST_SPRING_FORWARD' end,
                case when is_special_zone then 'SPECIAL_ZONE' end,
                case when is_ratecode_unknown then 'RATECODE_UNKNOWN' end,
                case when not is_financial_payment_eligible then 'PAY_NON_REV' end,
                case when has_negative_amount then 'AMT_NEG' end,
                case when is_high_amount then 'AMT_GT_1000' end,
                case when is_recon_missing then 'RECON_MISSING' end,
                case when (
                    not is_recon_missing
                    and abs(
                        (
                            fare_amount + extra + mta_tax + tip_amount
                            + tolls_amount + improvement_surcharge
                            + congestion_surcharge + airport_fee
                            + cbd_congestion_fee
                        ) - total_amount
                    ) > 0.01
                ) then 'RECON_MISMATCH' end,
                case when is_distance_outlier then 'DIST_OUTLIER' end,
                case when is_duration_outlier then 'DUR_OUTLIER' end,
                case when is_speed_outlier then 'SPD_OUTLIER' end,
                case when is_zero_passenger then 'PAX_ZERO' end,
                case when is_rare_passenger then 'PAX_RARE' end
            ],
            reason_code -> reason_code is not null
        ) as dq_flag_reason_codes
    from eligibility
),
with_reason_string as (
    select
        *,
        concat(dq_rule_ids, dq_flag_rule_ids) as all_dq_rule_ids,
        concat(dq_quarantine_reason_codes, dq_flag_reason_codes) as dq_reason_code_array,
        nullif(
            array_join(
                concat(dq_quarantine_reason_codes, dq_flag_reason_codes),
                '|'
            ),
            ''
        ) as dq_reason_codes,
        nullif(
            array_join(
                array_distinct(
                    transform(
                        concat(dq_quarantine_reason_codes, dq_flag_reason_codes),
                        code -> case code
                            when 'PICKUP_NULL' then 'PU_NULL'
                            when 'DROPOFF_NULL' then 'DO_NULL'
                            when 'LOC_NULL' then 'LOC_INVALID'
                            when 'LOC_UNMATCHED' then 'LOC_INVALID'
                            when 'DST_SPRING_FORWARD' then 'DST_WINDOW'
                            else code
                        end
                    )
                ),
                '|'
            ),
            ''
        ) as dq_brd_reason_codes
    from final_flags
)
select
    with_reason_string.*
from with_reason_string
