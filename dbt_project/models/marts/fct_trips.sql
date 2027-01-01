with trips as (
    select * from {{ ref('stg_yellow_tripdata') }}
),

zones as (
    select * from {{ ref('dim_taxi_zones') }}
)

select
    t.trip_id,
    t.vendor_id,
    t.pickup_datetime,
    t.dropoff_datetime,
    cast(t.pickup_datetime as date) as trip_date,
    t.passenger_count,
    t.trip_distance_miles,
    t.rate_code_id,
    t.store_and_fwd_flag,
    t.payment_type,
    t.pickup_location_id,
    pz.borough as pickup_borough,
    pz.zone as pickup_zone,
    t.dropoff_location_id,
    dz.borough as dropoff_borough,
    dz.zone as dropoff_zone,
    round(
        (
            extract(epoch from (t.dropoff_datetime - t.pickup_datetime)) / 60.0
        )::numeric,
        2
    ) as trip_duration_minutes,
    t.fare_amount_usd,
    t.extra_usd,
    t.mta_tax_usd,
    t.tip_amount_usd,
    t.tolls_amount_usd,
    t.improvement_surcharge_usd,
    t.congestion_surcharge_usd,
    t.airport_fee_usd,
    t.cbd_congestion_fee_usd,
    t.total_amount_usd,
    case
        when t.fare_amount_usd > 0
            then
                round(
                    ((t.tip_amount_usd / t.fare_amount_usd) * 100.0)::numeric, 2
                )
    end as tip_percentage,
    case
        when t.trip_distance_miles > 0
            then
                round(
                    (
                        t.total_amount_usd / t.trip_distance_miles::numeric
                    )::numeric,
                    2
                )
    end as revenue_per_mile_usd,
    t.source_file,
    t.ingested_at
from trips as t
left join zones as pz on t.pickup_location_id = pz.location_id
left join zones as dz on t.dropoff_location_id = dz.location_id
