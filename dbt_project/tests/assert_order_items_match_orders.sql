-- Fails if any order in fct_orders has zero items or net_items_usd diverging from fct_order_items.
with item_sums as (
    select
        order_id,
        count(*) as expected_line_count,
        cast(round(sum(net_item_amount_usd), 2) as decimal(12, 2)) as expected_net_items_usd
    from {{ ref('fct_order_items') }}
    group by order_id
)

select
    f.order_id,
    f.item_line_count,
    f.net_items_usd,
    coalesce(i.expected_line_count, 0) as expected_line_count,
    coalesce(i.expected_net_items_usd, cast(0.00 as decimal(12, 2))) as expected_net_items_usd
from {{ ref('fct_orders') }} as f
left join item_sums as i
    on f.order_id = i.order_id
where
    f.item_line_count <= 0
    or f.item_line_count != coalesce(i.expected_line_count, 0)
    or abs(f.net_items_usd - coalesce(i.expected_net_items_usd, cast(0.00 as decimal(12, 2)))) > 0.01
