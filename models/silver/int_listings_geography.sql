-- Keep every listing's cleaned monthly record.
with listings as (

    select *
    from {{ ref('stg_listings') }}

),

-- Hosts report suburbs, which this model maps to LGA codes.
suburb_lga as (

    select suburb_name, lga_name, lga_code
    from {{ ref('int_suburb_lga') }}

),

-- In the supplied listing files, listing_neighbourhood contains LGA names.
-- Match it directly to the LGA lookup rather than the suburb lookup.
lga_codes as (

    select lga_code, lga_name
    from {{ ref('stg_lga_code') }}

)

select
    listings.*,

    -- Geography of the listed property.
    listing_lga.lga_code as listing_lga_code,
    listing_lga.lga_name as listing_lga_name,

    -- Geography reported by the host; it may differ from the property's LGA.
    host_lga.lga_code as host_lga_code,
    host_lga.lga_name as host_neighbourhood_lga,

    -- Make missing geography visible without discarding the listing.
    case
        when listings.host_neighbourhood is null then 'missing'
        when listings.host_neighbourhood = 'OVERSEAS' then 'overseas'
        when host_lga.lga_code is null then 'unmatched'
        else 'matched'
    end as host_lga_mapping_status,

    case
        when listings.listing_neighbourhood is null then 'missing'
        when listing_lga.lga_code is null then 'unmatched'
        else 'matched'
    end as listing_lga_mapping_status

from listings

left join lga_codes as listing_lga
    on listings.listing_neighbourhood = listing_lga.lga_name

left join suburb_lga as host_lga
    on listings.host_neighbourhood = host_lga.suburb_name
