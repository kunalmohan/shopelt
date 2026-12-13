select
    i.order_id,
    i.line_no,
    i.product_id,
    p.category,
    i.quantity,
    i.unit_price_cents,
    i.quantity * i.unit_price_cents                                 as line_total_cents,
    i.quantity * i.unit_price_cents * fx.rate_to_usd * 0.01         as line_total_usd,
    o.placed_date,
    o.is_revenue
from {{ ref('stg_order_items') }} i
join {{ ref('fct_orders') }} o using (order_id)
join {{ ref('fx_rates') }} fx on fx.currency = o.currency
left join {{ ref('stg_products') }} p on p.product_id = i.product_id
