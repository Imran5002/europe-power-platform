{{ config(materialized='incremental', unique_key=['country_code', 'hour_utc'],
          incremental_strategy='delete+insert',
          indexes=[{'columns': ['country_code', 'hour_utc'], 'unique': true},
                   {'columns': ['date_local']}]) }}
-- One row per country and hour: price next to demand, supply and trade.
-- On incremental runs, an hour is rebuilt in full when any of its inputs changed.
with changed as (
    select country_code, hour_utc from {{ ref('stg_prices') }}
    {% if is_incremental() %} where {{ changed_since_last_run() }} {% endif %}
    union
    select country_code, hour_utc from {{ ref('int_load_checked') }}
    {% if is_incremental() %} where {{ changed_since_last_run() }} {% endif %}
    union
    select country_code, hour_utc from {{ ref('fct_generation_hourly') }}
    {% if is_incremental() %} where {{ changed_since_last_run() }} {% endif %}
    union
    select country_code, hour_utc from {{ ref('fct_flows_hourly') }}
    {% if is_incremental() %} where {{ changed_since_last_run() }} {% endif %}
),
generation as (
    select g.country_code, g.hour_utc,
        sum(generation_mw) filter (where source_group = 'wind')            as wind_mw,
        sum(generation_mw) filter (where source_group = 'solar')           as solar_mw,
        sum(generation_mw) filter (where source_group = 'hydro')           as hydro_mw,
        sum(generation_mw) filter (where source_group = 'other_renewable') as other_renewable_mw,
        sum(generation_mw) filter (where source_group = 'nuclear')         as nuclear_mw,
        sum(generation_mw) filter (where source_group = 'fossil')          as fossil_mw,
        sum(generation_mw) filter (where source_group = 'storage')         as storage_mw,
        sum(generation_mw) filter (where source_group = 'other')           as other_mw,
        sum(generation_mw)                                                 as generation_mw,
        max(g.loaded_at)                                                   as loaded_at
    from {{ ref('fct_generation_hourly') }} g
    join {{ ref('dim_energy_source') }} using (series_id)
    {% if is_incremental() %} join changed using (country_code, hour_utc) {% endif %}
    group by 1, 2
),
flows as (
    select f.country_code, f.hour_utc, sum(import_mw) as net_import_mw, max(f.loaded_at) as loaded_at
    from {{ ref('fct_flows_hourly') }} f
    {% if is_incremental() %} join changed using (country_code, hour_utc) {% endif %}
    group by 1, 2
)
select
    country_code, hour_utc,
    hour_utc at time zone c.timezone          as hour_local,
    (hour_utc at time zone c.timezone)::date  as date_local,
    p.price_eur_mwh,
    case when not l.is_suspect then l.reported_load_mw end as load_mw,
    coalesce(l.is_suspect, false)             as is_load_suspect,
    g.wind_mw, g.solar_mw, g.hydro_mw, g.other_renewable_mw, g.nuclear_mw, g.fossil_mw,
    g.storage_mw, g.other_mw, g.generation_mw, f.net_import_mw,
    case when not l.is_suspect then l.reported_load_mw - g.wind_mw - g.solar_mw end as residual_load_mw,
    case when not l.is_suspect
         then (g.wind_mw + g.solar_mw) / nullif(l.reported_load_mw, 0) end          as wind_solar_share,
    p.price_eur_mwh < 0                                    as is_negative_price,
    greatest(p.loaded_at, l.loaded_at, g.loaded_at, f.loaded_at) as loaded_at
from changed
join {{ ref('dim_country') }} c using (country_code)
left join {{ ref('stg_prices') }} p using (country_code, hour_utc)
left join {{ ref('int_load_checked') }} l using (country_code, hour_utc)
left join generation g using (country_code, hour_utc)
left join flows f using (country_code, hour_utc)
