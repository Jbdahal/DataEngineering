-- Read the Census medians and averages.
with source_data as (

    select *
    from {{ source('bronze', 'raw_census_g02') }}

),

cleaned as (

    select
        -- Remove the leading LGA prefix: LGA10050 becomes 10050.
        nullif(
            regexp_replace(upper(trim(lga_code_2016)), '^LGA', ''),
            ''
        ) as lga_code,

        -- These values describe the 2016 Census.
        2016 as census_year,

        -- Convert empty values to NULL, then convert text to numbers.
        cast(nullif(trim(median_age_persons), '') as integer)
            as median_age_persons,

        cast(nullif(trim(median_mortgage_repay_monthly), '') as numeric)
            as median_mortgage_repay_monthly,

        cast(nullif(trim(median_tot_prsnl_inc_weekly), '') as numeric)
            as median_tot_prsnl_inc_weekly,

        cast(nullif(trim(median_rent_weekly), '') as numeric)
            as median_rent_weekly,

        cast(nullif(trim(median_tot_fam_inc_weekly), '') as numeric)
            as median_tot_fam_inc_weekly,

        cast(nullif(trim(average_num_psns_per_bedroom), '') as numeric)
            as average_num_psns_per_bedroom,

        cast(nullif(trim(median_tot_hhd_inc_weekly), '') as numeric)
            as median_tot_hhd_inc_weekly,

        cast(nullif(trim(average_household_size), '') as numeric)
            as average_household_size

    from source_data

)

select *
from cleaned