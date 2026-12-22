select country_code, country_name, bidding_zone, timezone from {{ ref('countries') }}
