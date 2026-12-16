-- Reporting view: one row per host LGA and reporting month.
{{ config(materialized='view') }}

with historical_observations as (

    select
        h.host_lga_code as host_neighbourhood_lga_code,
        h.host_neighbourhood_lga,
        m.month_start,
        h.host_id,
        l.has_availability,
        f.estimated_revenue

    from {{ ref('fct_listing_month') }} as f

    -- Match the historical versions previously resolved by the fact model.
    join {{ ref('dim_host') }} as h
        on f.host_key = h.host_key
    join {{ ref('dim_listing') }} as l
        on f.listing_key = l.listing_key
    join {{ ref('dim_month') }} as m
        on f.month_key = m.month_key

)

select
    host_neighbourhood_lga_code,
    host_neighbourhood_lga,
    month_start,

    -- Include hosts with inactive listings, as well as active ones.
    count(distinct host_id) as distinct_hosts,

    -- Average over active listing observations, not over hosts.
    avg(estimated_revenue) filter (where has_availability is true)
        as average_estimated_revenue_per_active_listing,

    -- Active-listing revenue divided by all distinct hosts in this LGA/month.
    -- Zero revenue when there are no active listings; NULL if all estimates
    -- for active listings are unknown. Partial missingness is reported below.
    case
        when count(*) filter (where has_availability is true) = 0 then 0::numeric
        else sum(estimated_revenue) filter (where has_availability is true)
    end / nullif(count(distinct host_id), 0) as estimated_revenue_per_host,

    count(*) filter (where has_availability is true) as active_listings,
    count(*) filter (
        where has_availability is true and estimated_revenue is null
    ) as active_listings_missing_revenue

from historical_observations

-- Retain unknown/overseas host geography as a NULL-LGA group.
-- Do not invent an NSW LGA or silently discard those listing observations.
group by host_neighbourhood_lga_code, host_neighbourhood_lga, month_start
order by host_neighbourhood_lga, month_start
