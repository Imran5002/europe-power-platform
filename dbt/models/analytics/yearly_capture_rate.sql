-- Yearly capture rates rebuilt from hours, because averaging twelve monthly rates would be wrong
select country_code, extract(year from date_local)::int as year,
    count(*)                                                                   as hours,
    max(date_local)                                                            as last_day,
    avg(price_eur_mwh)                                                         as avg_price,
    count(*) filter (where is_negative_price)                                  as negative_hours,
    sum(price_eur_mwh * solar_mw) / nullif(sum(solar_mw), 0) / avg(price_eur_mwh) as solar_capture_rate,
    sum(price_eur_mwh * wind_mw) / nullif(sum(wind_mw), 0) / avg(price_eur_mwh)   as wind_capture_rate
from {{ ref('fct_market_hourly') }}
where price_eur_mwh is not null
group by 1, 2
