-- Staging model for GTFS vehicle position snapshots.
-- Standardizes types and converts Unix timestamp to Redshift-compatible UTC and CST dates.

with source_data as (
    select *
    from {{ source('raw', 'vehicle_positions') }}
),

typed as (
    select
        record_id,
        ingest_run_id,
        ingestion_ts,
        nullif(entity_id, '') as entity_id,
        nullif(trip_id, '') as trip_id,
        nullif(route_id, '') as route_id,
        nullif(start_time, '') as start_time,
        nullif(start_date, '') as start_date,
        nullif(vehicle_id, '') as vehicle_id,
        nullif(vehicle_label, '') as vehicle_label,
        nullif(license_plate, '') as license_plate,
        current_stop_sequence,
        nullif(stop_id, '') as stop_id,
        current_status,
        vehicle_timestamp,
        congestion_level,
        occupancy_status,
        latitude,
        longitude,
        bearing,
        speed,
        (timestamp 'epoch' + vehicle_timestamp * interval '1 second') as position_ts_utc,
        convert_timezone('UTC', 'America/Chicago', (timestamp 'epoch' + vehicle_timestamp * interval '1 second'))::date as service_date_cst
    from source_data
)

select *
from typed
