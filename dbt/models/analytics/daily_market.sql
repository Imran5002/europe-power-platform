select country_code, date_local,
    count(price_eur_mwh)                              as price_hours,
    avg(price_eur_mwh)                                as avg_price,
    min(price_eur_mwh)                                as min_price,
    max(price_eur_mwh)                                as max_price,
    max(price_eur_mwh) - min(price_eur_mwh)           as daily_spread,
    count(*) filter (where is_negative_price)         as negative_hours,
    sum(load_mw) / 1000                               as load_gwh,
    sum(wind_mw) / 1000                               as wind_gwh,
    sum(solar_mw) / 1000                              as solar_gwh,
    sum(net_import_mw) / 1000                         as net_import_gwh
from {{ ref('fct_market_hourly') }}
group by 1, 2
