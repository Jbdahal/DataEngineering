-- Read every monthly listing record already loaded by Airflow.
with source_data as (

    select *
    from {{ source('bronze', 'raw_listings') }}

),

cleaned as (

    select
        -- IDs identify records; bigint accommodates large source IDs.
        cast(nullif(trim(listing_id), '') as bigint) as listing_id,
        cast(nullif(trim(scrape_id), '') as bigint) as scrape_id,

        -- Parse the original ISO scrape date; do not substitute the file month.
        cast(nullif(trim(scraped_date), '') as date) as scraped_date,

        cast(nullif(trim(host_id), '') as bigint) as host_id,
        nullif(trim(host_name), '') as host_name,

        -- HOST_SINCE uses day/month/year, for example 23/9/2009.
        -- This is when the host joined, not a dimension-update timestamp.
        to_date(nullif(trim(host_since), ''), 'DD/MM/YYYY') as host_since,

        -- PostgreSQL converts t/f to true/false; blanks become NULL.
        cast(nullif(trim(host_is_superhost), '') as boolean) as host_is_superhost,

        -- Match the uppercased names in the suburb and LGA staging models.
        upper(nullif(trim(host_neighbourhood), '')) as host_neighbourhood,
        upper(nullif(trim(listing_neighbourhood), '')) as listing_neighbourhood,

        -- Preserve descriptive text, removing only surrounding whitespace.
        nullif(trim(property_type), '') as property_type,
        nullif(trim(room_type), '') as room_type,

        cast(nullif(trim(accommodates), '') as integer) as accommodates,
        cast(nullif(trim(price), '') as numeric) as price,
        cast(nullif(trim(has_availability), '') as boolean) as has_availability,
        cast(nullif(trim(availability_30), '') as integer) as availability_30,
        cast(nullif(trim(number_of_reviews), '') as integer) as number_of_reviews,

        -- Missing review scores are unknown, not zero.
        cast(nullif(trim(review_scores_rating), '') as numeric)
            as review_scores_rating,
        cast(nullif(trim(review_scores_accuracy), '') as numeric)
            as review_scores_accuracy,
        cast(nullif(trim(review_scores_cleanliness), '') as numeric)
            as review_scores_cleanliness,
        cast(nullif(trim(review_scores_checkin), '') as numeric)
            as review_scores_checkin,
        cast(nullif(trim(review_scores_communication), '') as numeric)
            as review_scores_communication,
        cast(nullif(trim(review_scores_value), '') as numeric)
            as review_scores_value,

        -- Loader-supplied file month is the reporting month.
        -- Keep it separate from scraped_date, including mismatched scrape dates.
        snapshot_month,

        -- Retain provenance for investigating unexpected values.
        source_file,
        loaded_at

    from source_data

)

-- Keep monthly history: no DISTINCT, latest-month filter, or silent deduplication.
select *
from cleaned
