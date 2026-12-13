-- Business-validity checks for every order. Bad orders are not deleted or hidden: they get a
-- reason here, are excluded from the marts, and are listed in `orders_rejected` so someone
-- can see (and tell the source team) what was refused and why.
with lines as (
    select
        order_id,
        count(*)                                                        as line_count,
        count(*) filter (where quantity is null or quantity <= 0)       as bad_quantity_lines,
        count(*) filter (where unit_price_cents is null
                            or unit_price_cents < 0)                    as bad_price_lines,
        sum(quantity * unit_price_cents)                                as total_cents
    from {{ ref('stg_order_items') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.status,
    o.currency,
    o.placed_at,
    o.coupon_code,
    o.updated_at,
    coalesce(l.line_count, 0)                                           as line_count,
    l.total_cents,
    nullif(concat_ws('; ',
        case when coalesce(l.line_count, 0) = 0 then 'no line items' end,
        case when l.bad_quantity_lines > 0 then 'non-positive or missing quantity' end,
        case when l.bad_price_lines > 0 then 'invalid unit price' end,
        case when c.customer_id is null then 'unknown customer' end,
        case when fx.currency is null then 'unknown or missing currency' end,
        case when o.placed_at is null then 'missing placed_at' end,
        case when o.status not in (
            {%- for s in var('known_statuses') %}'{{ s }}'{% if not loop.last %}, {% endif %}{% endfor -%}
        ) or o.status is null then 'unrecognised status' end
    ), '')                                                              as reject_reason
from {{ ref('stg_orders') }} o
left join lines l using (order_id)
left join {{ ref('stg_customers') }} c on c.customer_id = o.customer_id
left join {{ ref('fx_rates') }} fx on fx.currency = o.currency
