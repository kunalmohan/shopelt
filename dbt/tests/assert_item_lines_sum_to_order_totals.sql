-- The order total and its lines must agree to the cent, in every order.
select o.order_id, o.total_cents, sum(i.line_total_cents) as lines_cents
from {{ ref('fct_orders') }} o
join {{ ref('fct_order_items') }} i using (order_id)
group by o.order_id, o.total_cents
having o.total_cents <> sum(i.line_total_cents)
