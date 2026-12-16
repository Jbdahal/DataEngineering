{% snapshot snap_host %}

{{
    config(
        target_schema=target.schema ~ '_silver',
        unique_key='host_id',
        strategy='timestamp',
        updated_at='observed_at'
    )
}}

-- Read one observation per host for the latest loaded month.
select *
from {{ ref('int_host_entity') }}

{% endsnapshot %}