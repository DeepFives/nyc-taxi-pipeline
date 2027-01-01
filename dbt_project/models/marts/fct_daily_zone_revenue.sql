select
    md5(
        concat_ws(
            '|', cast(trip_date as text), cast(pickup_location_id as text)
        )
    ) as daily_zone_revenue_id,
    trip_date,
    pickup_location_id,
    pickup_borough,
    pickup_zone,
    count(*) as total_trips,
    sum(passenger_count) as total_passengers,
    round(sum(trip_distance_miles)::numeric, 2) as total_distance_miles,
    round(avg(trip_duration_minutes)::numeric, 2) as avg_trip_duration_minutes,
    sum(fare_amount_usd) as total_fare_amount_usd,
    sum(tip_amount_usd) as total_tip_amount_usd,
    sum(total_amount_usd) as total_revenue_usd,
    round((sum(total_amount_usd) / count(*))::numeric, 2)
        as avg_revenue_per_trip_usd
from {{ ref('fct_trips') }}
group by
    trip_date,
    pickup_location_id,
    pickup_borough,
    pickup_zone
