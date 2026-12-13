-- What the pipeline refused to count, and why. Watch this table: a sudden rise means the
-- source changed something, not that customers got worse at ordering.
select order_id, customer_id, status, currency, placed_at, line_count, total_cents,
       reject_reason, updated_at
from {{ ref('int_orders_checked') }}
where reject_reason is not null
