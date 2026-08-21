-- Staging model for GTFS vehicle position snapshots.
-- Standardizes raw fields and converts vehicle_timestamp to UTC timestamp.

with source_data as (
    select *
    from {{ source('raw_s3', 'vehicle_positions').include(database=false) }}
    where
        {% for partition in var('batch_partitions') %}
            (
                year = '{{ partition["year"] }}'
                and month = '{{ partition["month"] }}'
                and day = '{{ partition["day"] }}'
                and hour = '{{ partition["hour"] }}'
            ){% if not loop.last %} or{% endif %}
        {% endfor %}
),

typed as (
    select
        ingest_run_id,
        ingestion_ts,
        nullif(entity_id, '') as entity_id,
        nullif(trip_id, '') as trip_id,
        nullif(route_id, '') as route_id,
        nullif(vehicle_id, '') as vehicle_id,
        latitude,
        longitude,
        speed,
        vehicle_timestamp,
        (timestamp 'epoch' + vehicle_timestamp * interval '1 second') as position_ts_utc
    from source_data
)

select *
from typed
