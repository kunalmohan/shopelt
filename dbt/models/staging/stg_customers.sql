-- One row per customer: the latest version received. Columns are extracted from the raw JSON
-- by name, so a field the API starts sending (marketing_opt_in did) never breaks this model;
-- it simply is not used until someone adds a line here.
with latest as (
    select *
    from {{ source('raw', 'customers') }}
    qualify row_number() over (
        partition by id order by updated_at desc, _loaded_at desc, payload_sha
    ) = 1
)

select
    id                                                       as customer_id,
    lower(json_extract_string(payload, '$.email'))           as email,
    json_extract_string(payload, '$.name')                   as full_name,
    upper(json_extract_string(payload, '$.country'))         as country,
    try_cast(json_extract_string(payload, '$.created_at') as timestamptz) as created_at,
    try_cast(json_extract_string(payload, '$.marketing_opt_in') as boolean) as marketing_opt_in,
    updated_at
from latest
