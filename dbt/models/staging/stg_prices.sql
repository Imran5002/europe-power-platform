select country as country_code, hour_utc, value as price_eur_mwh, loaded_at
from {{ source('raw', 'readings_hourly') }}
where dataset = 'price'
