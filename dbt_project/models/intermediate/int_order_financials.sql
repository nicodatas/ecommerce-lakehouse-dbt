with item_totals as (
    select
        order_id,
        count(*) as item_line_count,
        sum(quantity) as total_units,
        cast(round(sum(quantity * unit_price_usd), 2) as decimal(12, 2)) as gross_items_usd,
        cast(round(sum(discount_usd), 2) as decimal(12, 2)) as total_discount_usd,
        cast(round(sum(net_item_amount_usd), 2) as decimal(12, 2)) as net_items_usd,
        max(ingest_date) as max_item_ingest_date
    from {{ ref('stg_order_items') }}
    group by order_id
),

payment_totals as (
    select
        order_id,
        count(*) as payment_count,
        cast(
            round(
                coalesce(sum(amount_usd) filter (where payment_status = 'captured'), 0.00),
                2
            ) as decimal(12, 2)
        ) as captured_amount_usd,
        cast(
            round(
                coalesce(sum(amount_usd) filter (where payment_status = 'authorized'), 0.00),
                2
            ) as decimal(12, 2)
        ) as authorized_amount_usd,
        cast(
            round(
                coalesce(sum(amount_usd) filter (where payment_status = 'refunded'), 0.00),
                2
            ) as decimal(12, 2)
        ) as refunded_amount_usd,
        cast(
            round(
                coalesce(sum(amount_usd) filter (where payment_status = 'captured'), 0.00)
                - coalesce(sum(amount_usd) filter (where payment_status = 'refunded'), 0.00),
                2
            ) as decimal(12, 2)
        ) as net_collected_usd,
        arg_max(payment_method, paid_at) as primary_payment_method,
        arg_max(payment_status, paid_at) as latest_payment_status,
        max(ingest_date) as max_payment_ingest_date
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
        greatest(
            o.ingest_date,
            coalesce(i.max_item_ingest_date, o.ingest_date),
            coalesce(p.max_payment_ingest_date, o.ingest_date)
        ) as effective_ingest_date,
        coalesce(i.item_line_count, 0) as item_line_count,
        coalesce(i.total_units, 0) as total_units,
        coalesce(i.gross_items_usd, cast(0.00 as decimal(12, 2))) as gross_items_usd,
        coalesce(i.total_discount_usd, cast(0.00 as decimal(12, 2))) as total_discount_usd,
        coalesce(i.net_items_usd, cast(0.00 as decimal(12, 2))) as net_items_usd,
        cast(
            round(coalesce(i.net_items_usd, cast(0.00 as decimal(12, 2))) + o.shipping_usd, 2)
            as decimal(12, 2)
        ) as order_total_usd,
        coalesce(p.payment_count, 0) as payment_count,
        coalesce(p.captured_amount_usd, cast(0.00 as decimal(12, 2))) as captured_amount_usd,
        coalesce(p.authorized_amount_usd, cast(0.00 as decimal(12, 2))) as authorized_amount_usd,
        coalesce(p.refunded_amount_usd, cast(0.00 as decimal(12, 2))) as refunded_amount_usd,
        coalesce(p.net_collected_usd, cast(0.00 as decimal(12, 2))) as net_collected_usd,
        p.primary_payment_method,
        p.latest_payment_status,
        cast(
            round(
                coalesce(p.net_collected_usd, cast(0.00 as decimal(12, 2)))
                - (coalesce(i.net_items_usd, cast(0.00 as decimal(12, 2))) + o.shipping_usd),
                2
            ) as decimal(12, 2)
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
        when order_status = 'cancelled' and abs(net_collected_usd) <= 0.01 then 'cancelled_voided'
        when order_status = 'refunded' and abs(net_collected_usd) <= 0.01 then 'refunded'
        when abs(payment_diff_usd) <= 0.01 then 'reconciled'
        when payment_diff_usd < -0.01 then 'partial_or_pending'
        else 'overpaid'
    end as reconciliation_status
from joined
