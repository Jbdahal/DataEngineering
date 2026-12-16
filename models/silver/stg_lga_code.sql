-- Read the original values from Bronze.
with source_data as (

    select *
    from {{ source('bronze', 'raw_lga_code') }}

),

-- Clean the values without modifying the Bronze table.
cleaned as (

    select
        -- Remove surrounding spaces; treat empty codes as missing.
        nullif(trim(lga_code), '') as lga_code,

        -- Standardize names so later joins use consistent formatting.
        upper(nullif(trim(lga_name), '')) as lga_name

    from source_data

)

select *
from cleaned