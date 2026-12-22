{{ config(warn_if='>0', error_if='>100') }}
select * from {{ ref('int_load_checked') }} where is_suspect
