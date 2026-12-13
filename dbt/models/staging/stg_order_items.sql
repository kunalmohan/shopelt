-- One row per order line, unnested from the order's JSON array. Values are cast with
-- try_cast, so a malformed line becomes NULL and is caught by the validity checks
-- downstream instead of failing the whole run.
with exploded as (
    select order_id, unnest(from_json(items, '["JSON"]')) as item
    from {{ ref('stg_orders') }}
    where items is not null
)

select
    order_id,
    try_cast(item ->> '$.line_no' as integer)            as line_no,
    item ->> '$.product_id'                              as product_id,
    try_cast(item ->> '$.quantity' as integer)           as quantity,
    try_cast(item ->> '$.unit_price_cents' as bigint)    as unit_price_cents
from exploded
