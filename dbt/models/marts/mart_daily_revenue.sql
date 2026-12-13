-- Revenue by the day the order was placed. "Revenue" = paid, shipped or delivered
-- (see vars in dbt_project.yml); cancelled, refunded and unpaid orders are excluded and
-- reported in their own columns. Rounded once, at the day level, after exact summation.
select
    placed_date,
    count(*)                                                        as orders,
    count(*) filter (where is_revenue)                              as revenue_orders,
    coalesce(round(sum(total_usd) filter (where is_revenue), 2), 0) as revenue_usd,
    count(*) filter (where status = 'cancelled')                    as cancelled_orders,
    count(*) filter (where status = 'refunded')                     as refunded_orders,
    coalesce(round(sum(total_usd) filter (where status = 'refunded'), 2), 0) as refunded_usd,
    round(avg(total_usd) filter (where is_revenue), 2)              as avg_order_value_usd
from {{ ref('fct_orders') }}
group by placed_date
order by placed_date
