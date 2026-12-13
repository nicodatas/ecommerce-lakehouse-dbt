with item_totals as (
    select
        order_id,
        count(*) as item_line_count,
        sum(quantity) as total_units,
        round(sum(quantity * unit_price_usd), 2) as gross_items_usd,
        round(sum(discount_usd), 2) as total_discount_usd,
        round(sum(net_item_amount_usd), 2) as net_items_usd
    from {{ ref('stg_order_items') }}
    group by order_id
),

payment_totals as (
    select
        order_id,
        count(*) as payment_count,
        round(sum(amount_usd), 2) as total_paid_usd,
        max(payment_method) as primary_payment_method,
        max(payment_status) as latest_payment_status
    from {{ ref('stg_payments') }}
    group by order_id
),

joined as (
    select
        o.order_id,
        o.customer_id,
        o.order_date,
        o.order_status,
        o.shipping_usd,
        o.updated_at,
        o.ingest_date,
        coalesce(i.item_line_count, 0) as item_line_count,
        coalesce(i.total_units, 0) as total_units,
        coalesce(i.gross_items_usd, 0.0) as gross_items_usd,
        coalesce(i.total_discount_usd, 0.0) as total_discount_usd,
        coalesce(i.net_items_usd, 0.0) as net_items_usd,
        round(coalesce(i.net_items_usd, 0.0) + o.shipping_usd, 2) as order_total_usd,
        coalesce(p.payment_count, 0) as payment_count,
        coalesce(p.total_paid_usd, 0.0) as total_paid_usd,
        p.primary_payment_method,
        p.latest_payment_status,
        round(
            coalesce(p.total_paid_usd, 0.0)
            - (coalesce(i.net_items_usd, 0.0) + o.shipping_usd),
            2
        ) as payment_diff_usd
    from {{ ref('stg_orders') }} as o
    left join item_totals as i
        on o.order_id = i.order_id
    left join payment_totals as p
        on o.order_id = p.order_id
)

select
    *,
    case
        when abs(payment_diff_usd) <= 0.01 then 'reconciled'
        when payment_diff_usd < -0.01 then 'partial_or_pending'
        else 'overpaid'
    end as reconciliation_status
from joined
