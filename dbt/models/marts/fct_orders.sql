-- Valid orders only, with money converted to USD using exact decimal arithmetic:
-- cents * rate * 0.01 stays DECIMAL, so sums have no floating-point drift.
select
    o.order_id,
    o.customer_id,
    o.status,
    o.currency,
    o.placed_at,
    cast(o.placed_at as date)                                       as placed_date,
    o.coupon_code,
    o.line_count,
    o.total_cents,
    o.total_cents * fx.rate_to_usd * 0.01                           as total_usd,
    o.status in (
        {%- for s in var('revenue_statuses') %}'{{ s }}'{% if not loop.last %}, {% endif %}{% endfor -%}
    )                                                               as is_revenue,
    o.updated_at
from {{ ref('int_orders_checked') }} o
join {{ ref('fx_rates') }} fx on fx.currency = o.currency
where o.reject_reason is null
