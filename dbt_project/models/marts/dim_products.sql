with item_perf as (
    select
        oi.product_id,
        count(distinct oi.order_id) as orders_count,
        sum(oi.quantity) as total_units_sold,
        round(sum(oi.net_item_amount_usd), 2) as total_net_revenue_usd
    from {{ ref('stg_order_items') }} as oi
    inner join {{ ref('stg_orders') }} as o
        on oi.order_id = o.order_id
    where o.order_status = 'completed'
    group by oi.product_id
)

select
    p.product_id,
    p.sku,
    p.product_name,
    p.category,
    p.unit_price_usd,
    p.unit_cost_usd,
    round(p.unit_price_usd - p.unit_cost_usd, 2) as unit_margin_usd,
    round((p.unit_price_usd - p.unit_cost_usd) / nullif(p.unit_price_usd, 0), 4) as gross_margin_pct,
    coalesce(ip.orders_count, 0) as completed_orders_count,
    coalesce(ip.total_units_sold, 0) as total_units_sold,
    coalesce(ip.total_net_revenue_usd, 0.0) as total_net_revenue_usd,
    p.updated_at
from {{ ref('stg_products') }} as p
left join item_perf as ip
    on p.product_id = ip.product_id
