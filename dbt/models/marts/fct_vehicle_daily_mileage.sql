-- Daily vehicle mileage and operational status summary (Redshift-compatible).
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
            when prev_latitude is null or prev_longitude is null then 0::float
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

route_ranks as (
    select
        service_date_cst,
        vehicle_id,
        route_id,
        row_number() over (
            partition by service_date_cst, vehicle_id
            order by count(*) desc
        ) as rn
    from base
    where route_id is not null
    group by service_date_cst, vehicle_id, route_id
),

dominant_routes as (
    select service_date_cst, vehicle_id, route_id as dominant_route_id
    from route_ranks
    where rn = 1
),

status_ranks as (
    select
        service_date_cst,
        vehicle_id,
        current_status,
        row_number() over (
            partition by service_date_cst, vehicle_id
            order by count(*) desc
        ) as rn
    from base
    where current_status is not null
    group by service_date_cst, vehicle_id, current_status
),

dominant_statuses as (
    select service_date_cst, vehicle_id, current_status as dominant_status
    from status_ranks
    where rn = 1
),

occupancy_ranks as (
    select
        service_date_cst,
        vehicle_id,
        occupancy_status,
        row_number() over (
            partition by service_date_cst, vehicle_id
            order by count(*) desc
        ) as rn
    from base
    where occupancy_status is not null
    group by service_date_cst, vehicle_id, occupancy_status
),

dominant_occupancies as (
    select service_date_cst, vehicle_id, occupancy_status as dominant_occupancy_status
    from occupancy_ranks
    where rn = 1
),

aggregated as (
    select
        s.service_date_cst as service_date,
        s.vehicle_id,
        sum(s.segment_km) as total_mileage_km,
        count(*) as ping_count,
        avg(s.speed) as avg_speed_mps,
        max(s.speed) as max_speed_mps,
        min(s.position_ts_utc) as first_seen_utc,
        max(s.position_ts_utc) as last_seen_utc
    from segments s
    group by s.service_date_cst, s.vehicle_id
)

select
    a.service_date,
    a.vehicle_id,
    a.total_mileage_km,
    a.ping_count,
    a.avg_speed_mps,
    a.max_speed_mps,
    dr.dominant_route_id,
    ds.dominant_status,
    do_occ.dominant_occupancy_status,
    a.first_seen_utc,
    a.last_seen_utc
from aggregated a
left join dominant_routes dr
    on a.service_date = dr.service_date_cst and a.vehicle_id = dr.vehicle_id
left join dominant_statuses ds
    on a.service_date = ds.service_date_cst and a.vehicle_id = ds.vehicle_id
left join dominant_occupancies do_occ
    on a.service_date = do_occ.service_date_cst and a.vehicle_id = do_occ.vehicle_id
