select country_code, extract(year from hour_local)::int as year, extract(month from hour_local)::int as month,
    extract(hour from hour_local)::int as hour_of_day,
    count(price_eur_mwh) as hours,
    count(*) filter (where is_negative_price) as negative_hours
from {{ ref('fct_market_hourly') }}
group by 1, 2, 3, 4
