with completed_orders as (
    select
        customer_id,
        date_trunc('month', order_date) as order_month,
        order_total_usd
    from {{ ref('fct_orders') }}
    where order_status = 'completed'
),

customer_cohorts as (
    select
        customer_id,
        min(order_month) as cohort_month
    from completed_orders
    group by customer_id
),

cohort_sizes as (
    select
        cohort_month,
        count(distinct customer_id) as cohort_size
    from customer_cohorts
    group by cohort_month
),

cohort_activity as (
    select
        cc.cohort_month,
        co.order_month,
        (
            (extract(year from co.order_month) - extract(year from cc.cohort_month)) * 12
            + (extract(month from co.order_month) - extract(month from cc.cohort_month))
        )::integer as cohort_index,
        count(distinct co.customer_id) as active_customers,
        round(sum(co.order_total_usd), 2) as cohort_revenue_usd
    from completed_orders as co
    inner join customer_cohorts as cc
        on co.customer_id = cc.customer_id
    group by cc.cohort_month, co.order_month
)

select
    ca.cohort_month,
    ca.order_month,
    ca.cohort_index,
    cs.cohort_size,
    ca.active_customers,
    round((ca.active_customers * 100.0) / nullif(cs.cohort_size, 0), 2) as retention_rate_pct,
    ca.cohort_revenue_usd
from cohort_activity as ca
inner join cohort_sizes as cs
    on ca.cohort_month = cs.cohort_month
order by ca.cohort_month, ca.cohort_index
