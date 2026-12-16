-- Cleaned Census medians and averages.
select *
from {{ ref('stg_census_g02') }}