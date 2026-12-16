{% snapshot snap_listing %}

{{
    config(
        target_schema=target.schema ~ '_silver',
        unique_key='listing_id',
        strategy='timestamp',
        updated_at='observed_at'
    )
}}

-- Read one observation per listing for the latest loaded month.
select *
from {{ ref('int_listing_entity') }}

{% endsnapshot %}