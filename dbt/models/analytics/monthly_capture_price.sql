-- Capture price = what each MWh of solar or wind actually earned, weighted by when it was produced.
-- Capture rate = capture price / average price. Below 1 means producing mostly in cheap hours.
with priced as (
    select country_code, date_trunc('month', date_local)::date as month_start,
           price_eur_mwh, greatest(wind_mw, 0) as wind_mw, greatest(solar_mw, 0) as solar_mw
    from {{ ref('fct_market_hourly') }}
    where price_eur_mwh is not null
),
by_month as (
    select country_code, month_start, count(*) as hours,
        avg(price_eur_mwh)                                                               as avg_price,
        sum(price_eur_mwh * solar_mw) / nullif(sum(solar_mw), 0)                         as solar_capture_price,
        sum(price_eur_mwh * wind_mw) / nullif(sum(wind_mw), 0)                           as wind_capture_price,
        sum(solar_mw) / 1000 as solar_gwh, sum(wind_mw) / 1000 as wind_gwh
    from priced group by 1, 2
)
select *,
    solar_capture_price / nullif(avg_price, 0) as solar_capture_rate,
    wind_capture_price / nullif(avg_price, 0)  as wind_capture_rate
from by_month
