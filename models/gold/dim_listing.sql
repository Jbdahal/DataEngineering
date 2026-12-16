-- Build a Gold dimension from the stored listing history.
-- Keep all versions so earlier monthly facts retain the correct attributes.
select
    -- Version key, distinct from the listing's stable natural ID.
    dbt_scd_id as listing_key,
    listing_id,
    host_id,
    listing_neighbourhood,
    listing_lga_code,
    property_type,
    room_type,
    accommodates,
    has_availability,

    observed_at,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current

from {{ ref('snap_listing') }}
