-- Production only. Load, consumption by storage, trade totals and ratios are other concepts that
-- the API returns in the same response; adding them up with generation would double count.
select r.country as country_code, r.hour_utc, r.series_id, r.value as generation_mw, r.loaded_at
from {{ source('raw', 'readings_hourly') }} r
join {{ ref('energy_sources') }} s using (series_id)
where r.dataset = 'public_power'
