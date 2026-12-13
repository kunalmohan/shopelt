{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert'
    )
}}

-- The current state of each order. Incremental: only raw rows loaded since the last run are
-- read, and an order is replaced only if the new version is strictly newer than the one
-- already here (so re-running, or re-reading the lookback overlap, changes nothing).
--
-- Reprocessing the boundary (>=) rather than skipping it is deliberate: two batches can
-- share a _loaded_at, and the guard below makes the extra read harmless.
-- Correctness check: `dbt build --full-refresh` must give the same table. tests/ has one.
with new_rows as (
    select *
    from {{ source('raw', 'orders') }}
    {% if is_incremental() %}
    where _loaded_at >= (select max(_loaded_at) from {{ this }})
    {% endif %}
),

latest as (
    select *
    from new_rows
    qualify row_number() over (
        partition by id order by updated_at desc, _loaded_at desc, payload_sha
    ) = 1
)

select
    id                                                       as order_id,
    json_extract_string(payload, '$.customer_id')            as customer_id,
    json_extract_string(payload, '$.status')                 as status,
    json_extract_string(payload, '$.currency')               as currency,
    try_cast(json_extract_string(payload, '$.placed_at') as timestamptz) as placed_at,
    json_extract_string(payload, '$.coupon_code')            as coupon_code,
    json_extract(payload, '$.items')                         as items,
    updated_at,
    _loaded_at
from latest
{% if is_incremental() %}
where not exists (
    select 1 from {{ this }} existing
    where existing.order_id = latest.id and existing.updated_at >= latest.updated_at
)
{% endif %}
