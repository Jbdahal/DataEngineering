-- Build a Gold dimension from the stored host history.
-- One row represents one historical version, not one host across all time.
select
    -- Version key: later facts can reference this exact historical row.
    dbt_scd_id as host_key,

    -- Natural ID: identifies the same host across all historical versions.
    host_id,
    host_name,
    host_since,
    host_is_superhost,
    host_neighbourhood,
    host_lga_code,
    host_neighbourhood_lga,
    host_lga_mapping_status,

    -- Monthly observation boundary and historical validity interval.
    observed_at,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,

    -- Convenient flag, but do not use it to join historical facts.
    (dbt_valid_to is null) as is_current

from {{ ref('snap_host') }}
