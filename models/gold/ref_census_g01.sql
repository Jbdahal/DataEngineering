-- Cleaned population and demographic counts.
-- Keep all Census areas, including unmatched reference codes.
select *
from {{ ref('stg_census_g01') }}