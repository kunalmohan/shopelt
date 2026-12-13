with latest as (
    select *
    from {{ source('raw', 'products') }}
    qualify row_number() over (
        partition by id order by updated_at desc, _loaded_at desc, payload_sha
    ) = 1
)

select
    id                                                       as product_id,
    json_extract_string(payload, '$.sku')                    as sku,
    json_extract_string(payload, '$.name')                   as product_name,
    json_extract_string(payload, '$.category')               as category,
    try_cast(json_extract_string(payload, '$.price_cents') as bigint) as list_price_usd_cents,
    updated_at
from latest
