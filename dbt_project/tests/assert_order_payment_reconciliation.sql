-- Fails if any completed order fails payment-to-order reconciliation beyond 1 cent rounding tolerance.
select
    order_id,
    order_total_usd,
    total_paid_usd,
    payment_diff_usd
from {{ ref('fct_orders') }}
where
    order_status = 'completed'
    and abs(payment_diff_usd) > 0.01
