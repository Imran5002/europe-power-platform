-- How much lower is the price when wind and solar cover 10 more points of demand?
-- Compares each hour only with the same hour of day in the same month and country, which removes
-- seasons, daily rhythm and fuel price levels. This is a regression slope with those groups as fixed
-- effects. It describes an association; imports, outages and neighbours' weather are not held constant.
with hours as (
    select country_code, extract(year from date_local)::int as year,
        price_eur_mwh - avg(price_eur_mwh) over same_hour           as price_diff,
        (wind_solar_share - avg(wind_solar_share) over same_hour) * 10 as share_diff_10pt
    from {{ ref('fct_market_hourly') }}
    where price_eur_mwh is not null and wind_solar_share is not null
    window same_hour as (partition by country_code, date_trunc('month', date_local), extract(hour from hour_local))
)
select country_code, year, count(*) as hours,
    sum(price_diff * share_diff_10pt) / nullif(sum(share_diff_10pt ^ 2), 0) as eur_per_10_points
from hours
group by 1, 2
