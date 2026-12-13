select order_id from {{ ref('fct_orders') }}
where order_id in (select order_id from {{ ref('orders_rejected') }})
