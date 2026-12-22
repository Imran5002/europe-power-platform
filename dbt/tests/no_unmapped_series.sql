-- A new production series in the API must be added to the energy_sources seed, not silently dropped.
select distinct series_id
from {{ source('raw', 'readings_hourly') }}
where dataset = 'public_power'
  and series_id not in (select series_id from {{ ref('energy_sources') }})
  and series_id not in ('load', 'residual_load', 'cross_border_electricity_trading',
                        'renewable_share_of_load', 'renewable_share_of_generation')
  and series_id not like '%consumption'
