{# Filter for incremental models: rows the pipeline loaded after this table was last built. #}
{% macro changed_since_last_run(column='loaded_at') -%}
    {{ column }} > (select coalesce(max(loaded_at), '-infinity'::timestamptz) from {{ this }})
{%- endmacro %}
