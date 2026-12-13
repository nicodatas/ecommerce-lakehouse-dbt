-- Fails if any order has negative gross, net, shipping, or total amounts.
select
    order_id,
    gross_items_usd,
    net_items_usd,
    shipping_usd,
    order_total_usd
from {{ ref('fct_orders') }}
where
    gross_items_usd < 0
    or net_items_usd < 0
    or shipping_usd < 0
    or order_total_usd < 0
