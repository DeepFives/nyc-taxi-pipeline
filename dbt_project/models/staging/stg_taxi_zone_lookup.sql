select
    location_id,
    trim(coalesce(nullif(borough, 'N/A'), 'Unknown')) as borough,
    trim(coalesce(nullif(zone, 'N/A'), 'Unknown')) as zone,
    trim(coalesce(nullif(service_zone, 'N/A'), 'Unknown')) as service_zone,
    source_file,
    ingested_at
from {{ source('raw', 'taxi_zone_lookup') }}
