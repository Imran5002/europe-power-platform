select series_id, source_name, source_group, is_renewable from {{ ref('energy_sources') }}
