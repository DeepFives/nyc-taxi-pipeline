select
    trip_id,
    pickup_datetime,
    dropoff_datetime,
    trip_duration_minutes
from {{ ref('fct_trips') }}
where
    trip_duration_minutes < 0
    or pickup_datetime > current_timestamp
