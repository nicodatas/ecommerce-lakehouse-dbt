{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert'
    )
}}

with financials as (
    select
        f.order_id,
        f.customer_id,
        f.order_date,
        date_trunc('month', f.order_date) as order_month,
        f.order_status,
        f.item_line_count,
        f.total_units,
        f.gross_items_usd,
        f.total_discount_usd,
        f.net_items_usd,
        f.shipping_usd,
        f.order_total_usd,
        f.payment_count,
        f.captured_amount_usd,
        f.authorized_amount_usd,
        f.refunded_amount_usd,
        f.net_collected_usd,
        f.payment_diff_usd,
        f.primary_payment_method,
        f.latest_payment_status,
        f.reconciliation_status,
        f.updated_at,
        f.ingest_date,
        f.effective_ingest_date
    from {{ ref('int_order_financials') }} as f
    {% if is_incremental() %}
        where f.effective_ingest_date >= (
            select coalesce(max(curr.effective_ingest_date), date '1900-01-01')
            from {{ this }} as curr
        )
    {% endif %}
)

select * from financials
