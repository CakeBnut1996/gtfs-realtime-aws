-- Final insights table for daily winners.
-- One row per service day: bus with the highest total mileage.

with ranked as (
    select
        service_date,
        vehicle_id,
        total_mileage_km,
        dominant_route_id,
        dominant_status,
        dominant_occupancy_status,
        ping_count,
        avg_speed_mps,
        max_speed_mps,
        first_seen_utc,
        last_seen_utc,
        row_number() over (
            partition by service_date
            order by total_mileage_km desc, ping_count desc
        ) as mileage_rank
    from {{ ref('fct_vehicle_daily_mileage') }}
)

select
    service_date,
    vehicle_id as top_mileage_vehicle_id,
    total_mileage_km,
    dominant_route_id,
    dominant_status,
    dominant_occupancy_status,
    ping_count,
    avg_speed_mps,
    max_speed_mps,
    first_seen_utc,
    last_seen_utc
from ranked
where mileage_rank = 1
