-- One row per suburb and LGA pair.
select
    -- Generate a stable key from both values.
    -- This distinguishes identically named suburbs in different LGAs.
    md5(
        jsonb_build_array(suburb_name, lga_code)::text
    ) as suburb_key,

    suburb_name,
    lga_name,

    -- Matches the key used in dim_lga.
    lga_code as lga_key

from {{ ref('int_suburb_lga') }}