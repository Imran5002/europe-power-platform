-- Average price in each 10-point band of wind + solar share of demand
select country_code, extract(year from date_local)::int as year,
    least(floor(wind_solar_share * 10), 10)::int * 10   as share_band_pct,
    count(*)                                            as hours,
    avg(price_eur_mwh)                                  as avg_price,
    avg(is_negative_price::int)                         as negative_price_rate
from {{ ref('fct_market_hourly') }}
where price_eur_mwh is not null and wind_solar_share >= 0
group by 1, 2, 3
