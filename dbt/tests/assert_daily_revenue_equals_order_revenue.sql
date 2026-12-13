-- The daily mart and the order facts are two routes to the same number. They may differ only
-- by the rounding of the daily figure (under half a cent per day).
select m.placed_date, m.revenue_usd, o.exact_usd
from {{ ref('mart_daily_revenue') }} m
join (
    select placed_date, sum(total_usd) as exact_usd
    from {{ ref('fct_orders') }} where is_revenue group by placed_date
) o using (placed_date)
where abs(m.revenue_usd - o.exact_usd) > 0.005
