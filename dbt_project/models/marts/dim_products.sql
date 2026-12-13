with item_perf as (
    select
        product_id,
        count(distinct order_id) as orders_count,
        sum(quantity) as total_units_sold,
        cast(round(sum(net_item_amount_usd), 2) as decimal(12, 2)) as total_net_revenue_usd,
        cast(round(sum(estimated_gross_profit_usd), 2) as decimal(12, 2)) as total_gross_profit_usd
    from {{ ref('fct_order_items') }}
    where order_status = 'completed'
    group by product_id
)

select
    p.product_id,
    p.sku,
    p.product_name,
    p.category,
    p.unit_price_usd,
    p.unit_cost_usd,
    cast(round(p.unit_price_usd - p.unit_cost_usd, 2) as decimal(12, 2)) as unit_margin_usd,
    round((p.unit_price_usd - p.unit_cost_usd) / nullif(p.unit_price_usd, 0), 4) as gross_margin_pct,
    coalesce(ip.orders_count, 0) as completed_orders_count,
    coalesce(ip.total_units_sold, 0) as total_units_sold,
    coalesce(ip.total_net_revenue_usd, cast(0.00 as decimal(12, 2))) as total_net_revenue_usd,
    coalesce(ip.total_gross_profit_usd, cast(0.00 as decimal(12, 2))) as total_gross_profit_usd,
    p.updated_at
from {{ ref('stg_products') }} as p
left join item_perf as ip
    on p.product_id = ip.product_id
