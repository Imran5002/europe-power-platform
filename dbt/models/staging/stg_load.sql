select country as country_code, hour_utc, value as load_mw, loaded_at
from {{ source('raw', 'readings_hourly') }}
where dataset = 'public_power' and series_id = 'load'
