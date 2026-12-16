-- Grain: one listing observation per reporting month.
-- Rebuild from all loaded months; never filter this fact to only the latest month.
with observations as (

    select *
    from {{ ref('int_listings_geography') }}

)

select
    -- Stable identifier for the listing/month pair.
    md5(jsonb_build_array(o.listing_id, o.snapshot_month)::text) as listing_month_key,
    o.listing_id,
    o.host_id,
    m.month_key,

    -- Version keys identify the descriptive attributes valid in this month.
    l.listing_key,
    h.host_key,
    listing_lga.lga_key as listing_lga_key,
    host_lga.lga_key as host_lga_key,
    host_suburb.suburb_key as host_suburb_key,

    -- Numerical observations are kept in the fact, not in dimension snapshots.
    o.price,
    o.availability_30,
    o.number_of_reviews,
    o.review_scores_rating,
    o.review_scores_accuracy,
    o.review_scores_cleanliness,
    o.review_scores_checkin,
    o.review_scores_communication,
    o.review_scores_value,

    -- Assignment proxy for stays, not confirmed bookings.
    -- Inactive listings contribute zero; missing/invalid inputs remain unknown.
    case
        when o.has_availability is false then 0
        when o.has_availability is true
             and o.availability_30 between 0 and 30
        then 30 - o.availability_30
        else null
    end as estimated_stays,

    -- Estimated revenue is stays multiplied by the observed price.
    case
        when o.has_availability is false then 0::numeric
        when o.has_availability is true
             and o.availability_30 between 0 and 30
             and o.price >= 0
        then (30 - o.availability_30) * o.price
        else null
    end as estimated_revenue

from observations as o

-- Left joins expose missing dimension matches instead of silently losing facts.
left join {{ ref('dim_month') }} as m
    on o.snapshot_month = m.month_start

-- SCD2 matching: start is inclusive and end is exclusive.
left join {{ ref('dim_listing') }} as l
    on o.listing_id = l.listing_id
    and cast(o.snapshot_month as timestamp) >= l.valid_from
    and (cast(o.snapshot_month as timestamp) < l.valid_to or l.valid_to is null)

left join {{ ref('dim_host') }} as h
    on o.host_id = h.host_id
    and cast(o.snapshot_month as timestamp) >= h.valid_from
    and (cast(o.snapshot_month as timestamp) < h.valid_to or h.valid_to is null)

left join {{ ref('dim_lga') }} as listing_lga
    on l.listing_lga_code = listing_lga.lga_code

left join {{ ref('dim_lga') }} as host_lga
    on h.host_lga_code = host_lga.lga_code

left join {{ ref('dim_suburb') }} as host_suburb
    on h.host_neighbourhood = host_suburb.suburb_name
    and h.host_lga_code = host_suburb.lga_key
