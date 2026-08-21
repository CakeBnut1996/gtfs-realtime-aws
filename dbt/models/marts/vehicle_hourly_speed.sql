-- Hourly vehicle average speed model.
-- Truncates vehicle timestamps to the hour and computes average speed for each vehicle.

with stg as (
    select
        vehicle_id,
        speed,
        date_trunc('hour', position_ts_utc) as hour
    from {{ ref('stg_vehicle_positions').include(database=false) }}
    where vehicle_id is not null
      and speed is not null
      and position_ts_utc is not null
      and position_ts_utc >= timestamp '{{ var("window_start") }}'
      and position_ts_utc < timestamp '{{ var("window_end") }}'
)

select
    vehicle_id,
    hour,
    avg(speed) as avg_speed
from stg
group by vehicle_id, hour
