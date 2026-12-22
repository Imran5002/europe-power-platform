{{ config(warn_if='>0', error_if='>200') }}
-- One row per hour without a price, between the first and last price of each country.
-- The API itself has a few holes, so a handful is a warning. Many means something broke.
-- Counting in UTC keeps the 23 and 25 hour days around clock changes correct.
with bounds as (
    select country_code, min(hour_utc) as first_hour, max(hour_utc) as last_hour
    from {{ ref('stg_prices') }} group by 1
)
select b.country_code, h as hour_utc
from bounds b
cross join lateral generate_series(b.first_hour, b.last_hour, interval '1 hour') h
left join {{ ref('stg_prices') }} p on p.country_code = b.country_code and p.hour_utc = h
where p.hour_utc is null
