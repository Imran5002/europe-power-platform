{{ config(materialized='incremental', unique_key=['country_code', 'hour_utc', 'series_id'],
          incremental_strategy='delete+insert',
          indexes=[{'columns': ['country_code', 'hour_utc', 'series_id'], 'unique': true},
                   {'columns': ['loaded_at'], 'type': 'brin'}]) }}
select country_code, hour_utc, series_id, generation_mw, loaded_at
from {{ ref('stg_generation') }}
{% if is_incremental() %} where {{ changed_since_last_run() }} {% endif %}
