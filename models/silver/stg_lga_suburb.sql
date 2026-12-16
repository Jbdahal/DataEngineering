-- Read the original suburb-to-LGA mapping.
with source_data as (

    select *
    from {{ source('bronze', 'raw_lga_suburb') }}

),

-- Standardize names without changing Bronze.
cleaned as (

    select
        -- Match the formatting in stg_lga_code.
        upper(nullif(trim(lga_name), '')) as lga_name,

        -- Remove surrounding spaces, treat empty names as NULL,
        -- and convert suburb names to uppercase.
        upper(nullif(trim(suburb_name), '')) as suburb_name

    from source_data

)

select *
from cleaned