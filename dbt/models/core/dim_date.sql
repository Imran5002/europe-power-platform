select
    d::date                                   as date_day,
    extract(year from d)::int                 as year,
    extract(month from d)::int                as month,
    date_trunc('month', d)::date              as month_start,
    extract(isodow from d)::int               as iso_weekday,
    extract(isodow from d) in (6, 7)          as is_weekend,
    case when extract(month from d) in (12, 1, 2) then 'winter'
         when extract(month from d) in (3, 4, 5) then 'spring'
         when extract(month from d) in (6, 7, 8) then 'summer' else 'autumn' end as season
from generate_series('2023-01-01'::date, '2030-12-31'::date, interval '1 day') d
