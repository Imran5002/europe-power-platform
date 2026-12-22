-- Demand readings that are far from the country's median for the month are measurement glitches
-- (Switzerland on 1 July 2026: 48 MW against a usual 7,500). They are flagged, not deleted.
-- Genuine demand was almost never below 0.4 or above 1.6 times the median in 2023-2026.
with monthly as (
    select country_code, date_trunc('month', hour_utc at time zone 'UTC') as month_utc,
           percentile_cont(0.5) within group (order by load_mw) as median_mw
    from {{ ref('stg_load') }} group by 1, 2
)
select l.country_code, l.hour_utc, l.load_mw as reported_load_mw, m.median_mw,
       l.load_mw not between 0.35 * m.median_mw and 2 * m.median_mw as is_suspect,
       l.loaded_at
from {{ ref('stg_load') }} l
join monthly m on m.country_code = l.country_code
              and m.month_utc = date_trunc('month', l.hour_utc at time zone 'UTC')
