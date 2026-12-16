-- Reporting view: one row per property type, room type, capacity, and reporting month.
{{ config(materialized='view') }}

with historical_observations as (

    select
        l.property_type,
        l.room_type,
        l.accommodates,
        m.month_start,
        l.has_availability,
        h.host_id,
        h.host_is_superhost,
        f.price,
        f.review_scores_rating,
        f.estimated_stays,
        f.estimated_revenue

    from {{ ref('fct_listing_month') }} as f

    -- Exact version keys retain the SCD2 match resolved by the fact model.
    join {{ ref('dim_listing') }} as l
        on f.listing_key = l.listing_key
    join {{ ref('dim_host') }} as h
        on f.host_key = h.host_key
    join {{ ref('dim_month') }} as m
        on f.month_key = m.month_key

),

monthly_metrics as (

    select
        property_type,
        room_type,
        accommodates,
        month_start,
        count(*) as total_listings,
        count(*) filter (where has_availability is true) as active_listings,
        count(*) filter (where has_availability is false) as inactive_listings,

        -- Keep unknown availability distinct from explicitly inactive listings.
        count(*) filter (where has_availability is null) as unknown_availability_listings,

        100.0 * count(*) filter (where has_availability is true)
            / nullif(count(*), 0) as active_listings_rate,

        min(price) filter (where has_availability is true) as minimum_price,
        max(price) filter (where has_availability is true) as maximum_price,
        percentile_cont(0.5) within group (order by price)
            filter (where has_availability is true) as median_price,
        avg(price) filter (where has_availability is true) as average_price,

        -- Count natural host IDs, not historical version keys or listing rows.
        count(distinct host_id) as distinct_hosts,
        100.0 * count(distinct host_id) filter (where host_is_superhost is true)
            / nullif(count(distinct host_id), 0) as superhost_rate,

        avg(review_scores_rating) filter (where has_availability is true)
            as average_review_scores_rating,

        -- A group with no active listings has zero stays, not missing stays.
        case
            when count(*) filter (where has_availability is true) = 0 then 0
            else sum(estimated_stays) filter (where has_availability is true)
        end as total_number_of_stays,

        avg(estimated_revenue) filter (where has_availability is true)
            as average_estimated_revenue_per_active_listing,

        -- Useful diagnostics: NULL estimates are not silently converted to zero.
        count(*) filter (
            where has_availability is true and estimated_revenue is null
        ) as active_listings_missing_revenue

    from historical_observations
    group by property_type, room_type, accommodates, month_start

),

previous_month as (

    select
        monthly_metrics.*,
        lag(month_start) over property_month as previous_month_start,
        lag(active_listings) over property_month as previous_active_listings,
        lag(inactive_listings) over property_month as previous_inactive_listings

    from monthly_metrics
    window property_month as (
        partition by property_type, room_type, accommodates order by month_start
    )

)

select
    property_type,
    room_type,
    accommodates,
    month_start,
    total_listings,
    active_listings,
    inactive_listings,
    unknown_availability_listings,
    active_listings_rate,
    minimum_price,
    maximum_price,
    median_price,
    average_price,
    distinct_hosts,
    superhost_rate,
    average_review_scores_rating,

    -- Compare adjacent calendar months only. First month or zero baseline => NULL.
    case when previous_month_start = (month_start - interval '1 month')::date
        then 100.0 * (active_listings - previous_active_listings)
            / nullif(previous_active_listings, 0)
    end as active_listings_percentage_change,

    case when previous_month_start = (month_start - interval '1 month')::date
        then 100.0 * (inactive_listings - previous_inactive_listings)
            / nullif(previous_inactive_listings, 0)
    end as inactive_listings_percentage_change,

    total_number_of_stays,
    average_estimated_revenue_per_active_listing,
    active_listings_missing_revenue

from previous_month
order by property_type, room_type, accommodates, month_start
