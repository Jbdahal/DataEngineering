-- One row per reporting month present in the listing data.
select distinct
    cast(extract(year from snapshot_month) * 100
         + extract(month from snapshot_month) as integer) as month_key,
    snapshot_month as month_start,
    cast(extract(year from snapshot_month) as integer) as year_number,
    cast(extract(month from snapshot_month) as integer) as month_number

from {{ ref('stg_listings') }}
