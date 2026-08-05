-- Daily vehicle mileage and operational status summary.
-- Distance is computed by summing Haversine segments between consecutive pings.

with base as (
    select
        service_date_cst,
        vehicle_id,
        route_id,
        current_status,
        occupancy_status,
        speed,
        position_ts_utc,
        latitude,
        longitude
    from {{ ref('stg_vehicle_positions') }}
    where vehicle_id is not null
      and position_ts_utc is not null
      and latitude is not null
      and longitude is not null
),

ordered as (
    select
        service_date_cst,
        vehicle_id,
        route_id,
        current_status,
        occupancy_status,
        speed,
        position_ts_utc,
        latitude,
        longitude,
        lag(latitude) over (
            partition by service_date_cst, vehicle_id
            order by position_ts_utc
        ) as prev_latitude,
        lag(longitude) over (
            partition by service_date_cst, vehicle_id
            order by position_ts_utc
        ) as prev_longitude
    from base
),

segments as (
    select
        service_date_cst,
        vehicle_id,
        route_id,
        current_status,
        occupancy_status,
        speed,
        position_ts_utc,
        case
            when prev_latitude is null or prev_longitude is null then 0::double precision
            else 2 * 6371 * asin(
                sqrt(
                    power(sin(radians((latitude - prev_latitude) / 2)), 2)
                    + cos(radians(prev_latitude))
                    * cos(radians(latitude))
                    * power(sin(radians((longitude - prev_longitude) / 2)), 2)
                )
            )
        end as segment_km
    from ordered
),

aggregated as (
    select
        service_date_cst as service_date,
        vehicle_id,
        sum(segment_km) as total_mileage_km,
        count(*) as ping_count,
        avg(speed) as avg_speed_mps,
        max(speed) as max_speed_mps,
        mode() within group (order by route_id) as dominant_route_id,
        mode() within group (order by current_status) as dominant_status,
        mode() within group (order by occupancy_status) as dominant_occupancy_status,
        min(position_ts_utc) as first_seen_utc,
        max(position_ts_utc) as last_seen_utc
    from segments
    group by service_date_cst, vehicle_id
)

select *
from aggregated
