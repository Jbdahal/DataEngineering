-- One row per LGA in the reference lookup.
select
    -- The supplied LGA code is a stable identifier.
    lga_code as lga_key,
    lga_code,
    lga_name

from {{ ref('stg_lga_code') }}