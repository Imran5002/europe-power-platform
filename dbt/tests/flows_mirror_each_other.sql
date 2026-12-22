-- What Germany imports from France must equal what France exports to Germany.
-- The two sides come from separate API calls, so this checks the pipeline end to end.
with named as (
    select f.country_code, f.hour_utc, n.country_code as other_code, f.import_mw
    from {{ ref('fct_flows_hourly') }} f
    join {{ ref('dim_country') }} n on n.country_name = initcap(replace(f.neighbour, '_', ' '))
)
select a.country_code, a.other_code, a.hour_utc, a.import_mw, b.import_mw as mirror_mw
from named a
join named b on b.country_code = a.other_code and b.other_code = a.country_code and b.hour_utc = a.hour_utc
where abs(a.import_mw + b.import_mw) > 1
