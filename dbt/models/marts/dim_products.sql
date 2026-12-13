select
    p.product_id,
    p.sku,
    p.product_name,
    p.category,
    p.list_price_usd_cents * 0.01                                   as list_price_usd,
    coalesce(sum(i.quantity) filter (where i.is_revenue), 0)        as units_sold,
    coalesce(round(sum(i.line_total_usd) filter (where i.is_revenue), 2), 0) as revenue_usd
from {{ ref('stg_products') }} p
left join {{ ref('fct_order_items') }} i using (product_id)
group by all
