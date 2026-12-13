-- Fails if:
-- 1) any completed order has net collected cash differing from order_total_usd beyond 1 cent, or
-- 2) any refunded or cancelled order still holds non-zero net collected cash beyond 1 cent.
select
    order_id,
    order_status,
    order_total_usd,
    captured_amount_usd,
    refunded_amount_usd,
    net_collected_usd,
    payment_diff_usd
from {{ ref('fct_orders') }}
where
    (
        order_status = 'completed'
        and abs(payment_diff_usd) > 0.01
    )
    or (
        order_status in ('refunded', 'cancelled')
        and abs(net_collected_usd) > 0.01
    )
