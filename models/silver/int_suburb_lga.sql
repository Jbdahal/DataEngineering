-- Read the cleaned suburb model.
with suburbs as (

    select lga_name, suburb_name
    from {{ ref('stg_lga_suburb') }}

),

-- Read the cleaned LGA-code model.
lga_codes as (

    select lga_code, lga_name
    from {{ ref('stg_lga_code') }}

)

select
    suburbs.suburb_name,
    suburbs.lga_name,
    lga_codes.lga_code

from suburbs

-- Match the LGA names to obtain each suburb's LGA code.
-- Keep unmatched suburbs; their lga_code will be NULL.
left join lga_codes
    on suburbs.lga_name = lga_codes.lga_name