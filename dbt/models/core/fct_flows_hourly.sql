{{ config(materialized='incremental', unique_key=['country_code', 'hour_utc', 'neighbour'],
          incremental_strategy='delete+insert',
          indexes=[{'columns': ['country_code', 'hour_utc', 'neighbour'], 'unique': true},
                   {'columns': ['loaded_at'], 'type': 'brin'}]) }}
select country_code, hour_utc, neighbour, import_mw, loaded_at
from {{ ref('stg_flows') }}
{% if is_incremental() %} where {{ changed_since_last_run() }} {% endif %}
