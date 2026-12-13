-- Nothing may vanish between staging and the marts: each staged order is either a fact or
-- a recorded rejection.
select s.n as staged, f.n as facts, r.n as rejected
from (select count(*) n from {{ ref('stg_orders') }}) s,
     (select count(*) n from {{ ref('fct_orders') }}) f,
     (select count(*) n from {{ ref('orders_rejected') }}) r
where s.n <> f.n + r.n
