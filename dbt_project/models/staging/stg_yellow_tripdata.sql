with source as (
    select
        *,
        to_date(
            nullif(substring(source_file from '([0-9]{4}-[0-9]{2})'), ''),
            'YYYY-MM'
        ) as file_month_start
    from {{ source('raw', 'yellow_tripdata') }}
),

renamed as (
    select
        md5(
            concat_ws(
                '|',
                coalesce(cast(vendor_id as integer)::text, ''),
                coalesce(tpep_pickup_datetime::text, ''),
                coalesce(tpep_dropoff_datetime::text, ''),
                coalesce(cast(pu_location_id as integer)::text, ''),
                coalesce(cast(do_location_id as integer)::text, ''),
                coalesce(cast(fare_amount as decimal(12, 2))::text, ''),
                coalesce(cast(total_amount as decimal(12, 2))::text, '')
            )
        ) as trip_id,
        cast(vendor_id as integer) as vendor_id,
        tpep_pickup_datetime as pickup_datetime,
        tpep_dropoff_datetime as dropoff_datetime,
        cast(passenger_count as integer) as passenger_count,
        trip_distance as trip_distance_miles,
        cast(ratecode_id as integer) as rate_code_id,
        upper(trim(store_and_fwd_flag)) as store_and_fwd_flag,
        cast(pu_location_id as integer) as pickup_location_id,
        cast(do_location_id as integer) as dropoff_location_id,
        cast(payment_type as integer) as payment_type,
        cast(fare_amount as decimal(12, 2)) as fare_amount_usd,
        cast(extra as decimal(12, 2)) as extra_usd,
        cast(mta_tax as decimal(12, 2)) as mta_tax_usd,
        cast(tip_amount as decimal(12, 2)) as tip_amount_usd,
        cast(tolls_amount as decimal(12, 2)) as tolls_amount_usd,
        cast(improvement_surcharge as decimal(12, 2))
            as improvement_surcharge_usd,
        cast(congestion_surcharge as decimal(12, 2))
            as congestion_surcharge_usd,
        cast(airport_fee as decimal(12, 2)) as airport_fee_usd,
        cast(cbd_congestion_fee as decimal(12, 2)) as cbd_congestion_fee_usd,
        cast(total_amount as decimal(12, 2)) as total_amount_usd,
        source_file,
        file_month_start,
        ingested_at
    from source
),

filtered as (
    select *
    from renamed
    where
        passenger_count > 0
        and trip_distance_miles > 0
        and total_amount_usd >= 0
        and dropoff_datetime >= pickup_datetime
        and pickup_datetime >= file_month_start
        and pickup_datetime < file_month_start + interval '1 month'
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by trip_id
            order by ingested_at desc, source_file desc
        ) as row_num
    from filtered
)

select
    trip_id,
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    passenger_count,
    trip_distance_miles,
    rate_code_id,
    store_and_fwd_flag,
    pickup_location_id,
    dropoff_location_id,
    payment_type,
    fare_amount_usd,
    extra_usd,
    mta_tax_usd,
    tip_amount_usd,
    tolls_amount_usd,
    improvement_surcharge_usd,
    congestion_surcharge_usd,
    airport_fee_usd,
    cbd_congestion_fee_usd,
    total_amount_usd,
    source_file,
    ingested_at
from deduplicated
where row_num = 1
