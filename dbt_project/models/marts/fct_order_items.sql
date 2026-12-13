with items as (
    select
        oi.order_item_id,
        oi.order_id,
        o.customer_id,
        oi.product_id,
        o.order_date,
        date_trunc('month', o.order_date) as order_month,
        o.order_status,
        oi.quantity,
        oi.unit_price_usd,
        cast(round(oi.quantity * oi.unit_price_usd, 2) as decimal(12, 2)) as gross_item_amount_usd,
        oi.discount_usd,
        oi.net_item_amount_usd,
        p.unit_cost_usd,
        cast(round(oi.quantity * p.unit_cost_usd, 2) as decimal(12, 2)) as estimated_cogs_usd,
        cast(
            round(oi.net_item_amount_usd - (oi.quantity * p.unit_cost_usd), 2)
            as decimal(12, 2)
        ) as estimated_gross_profit_usd,
        oi.ingest_date
    from {{ ref('stg_order_items') }} as oi
    inner join {{ ref('fct_orders') }} as o
        on oi.order_id = o.order_id
    left join {{ ref('stg_products') }} as p
        on oi.product_id = p.product_id
)

select * from items
