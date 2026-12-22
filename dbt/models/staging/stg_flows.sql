-- Positive = import from the neighbour, negative = export to it.
select country as country_code, hour_utc, series_id as neighbour, value as import_mw, loaded_at
from {{ source('raw', 'readings_hourly') }}
where dataset = 'cbpf' and series_id <> 'sum'
