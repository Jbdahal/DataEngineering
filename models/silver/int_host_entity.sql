-- Hosts can own multiple listings; snapshot inputs need one row per host.
with latest_month as (

    select max(snapshot_month) as snapshot_month
    from {{ ref('int_listings_geography') }}

),

ranked_hosts as (

    select
        listings.host_id,
        listings.host_name,
        listings.host_since,
        listings.host_is_superhost,
        listings.host_neighbourhood,
        listings.host_lga_code,
        listings.host_neighbourhood_lga,
        listings.host_lga_mapping_status,
        cast(listings.snapshot_month as timestamp) as observed_at,

        -- If observations conflict, choose the latest scrape within the month.
        -- Ignore scrape dates outside the file month when choosing recency.
        -- Lowest listing ID breaks ties deterministically.
        row_number() over (
            partition by listings.host_id
            order by
                case
                    when date_trunc('month', listings.scraped_date)::date
                         = listings.snapshot_month
                    then listings.scraped_date
                end desc nulls last,
                listings.listing_id asc
        ) as host_row_number

    from {{ ref('int_listings_geography') }} as listings
    join latest_month
        on listings.snapshot_month = latest_month.snapshot_month

)

select
    host_id,
    host_name,
    host_since,
    host_is_superhost,
    host_neighbourhood,
    host_lga_code,
    host_neighbourhood_lga,
    host_lga_mapping_status,
    observed_at

from ranked_hosts
where host_row_number = 1
