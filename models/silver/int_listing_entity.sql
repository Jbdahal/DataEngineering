-- Snapshot input: one listing record for the latest loaded reporting month.
-- Process each month's dbt snapshots before loading the following month.
with latest_month as (

    select max(snapshot_month) as snapshot_month
    from {{ ref('int_listings_geography') }}

)

select
    listings.listing_id,
    listings.host_id,
    listings.listing_neighbourhood,
    listings.listing_lga_code,
    listings.property_type,
    listings.room_type,
    listings.accommodates,
    listings.has_availability,

    -- Monthly observation time, not when the data was loaded into PostgreSQL.
    -- Retain the original scraped_date in the staging model for investigation.
    cast(listings.snapshot_month as timestamp) as observed_at

from {{ ref('int_listings_geography') }} as listings
join latest_month
    on listings.snapshot_month = latest_month.snapshot_month
