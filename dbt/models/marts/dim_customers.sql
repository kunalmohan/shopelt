select
    c.customer_id,
    c.email,
    c.full_name,
    c.country,
    c.marketing_opt_in,
    c.created_at,
    min(o.placed_at)                                                as first_order_at,
    count(o.order_id)                                               as orders_count,
    coalesce(round(sum(o.total_usd) filter (where o.is_revenue), 2), 0) as lifetime_revenue_usd
from {{ ref('stg_customers') }} c
left join {{ ref('fct_orders') }} o using (customer_id)
group by all
