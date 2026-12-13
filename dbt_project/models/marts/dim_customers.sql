with current_customers as (
    select
        dbt_scd_id as customer_sk,
        customer_id,
        email,
        country,
        city,
        loyalty_tier,
        signup_date,
        updated_at,
        dbt_valid_from as valid_from
    from {{ ref('snap_customers') }}
    where dbt_valid_to is null
),

order_stats as (
    select
        customer_id,
        count(*) as total_orders,
        count(*) filter (where order_status = 'completed') as completed_orders,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        cast(
            round(
                coalesce(sum(order_total_usd) filter (where order_status = 'completed'), 0.00),
                2
            ) as decimal(12, 2)
        ) as lifetime_revenue_usd,
        cast(
            round(
                coalesce(avg(order_total_usd) filter (where order_status = 'completed'), 0.00),
                2
            ) as decimal(12, 2)
        ) as avg_order_value_usd
    from {{ ref('fct_orders') }}
    group by customer_id
)

select
    c.customer_sk,
    c.customer_id,
    c.email,
    c.country,
    c.city,
    c.loyalty_tier,
    c.signup_date,
    coalesce(o.total_orders, 0) as total_orders,
    coalesce(o.completed_orders, 0) as completed_orders,
    o.first_order_date,
    o.last_order_date,
    coalesce(o.lifetime_revenue_usd, cast(0.00 as decimal(12, 2))) as lifetime_revenue_usd,
    coalesce(o.avg_order_value_usd, cast(0.00 as decimal(12, 2))) as avg_order_value_usd,
    c.valid_from,
    c.updated_at
from current_customers as c
left join order_stats as o
    on c.customer_id = o.customer_id
