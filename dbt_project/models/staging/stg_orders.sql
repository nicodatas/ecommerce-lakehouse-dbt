with raw_orders as (
    select
        cast(order_id as varchar) as order_id,
        cast(customer_id as varchar) as customer_id,
        cast(order_date as date) as order_date,
        lower(trim(cast(status as varchar))) as order_status,
        cast(shipping_usd as decimal(12, 2)) as shipping_usd,
        cast(updated_at as timestamp) as updated_at,
        cast(ingest_date as date) as ingest_date
    from {{ source('raw_ecommerce', 'orders') }}
),

deduplicated as (
    select *
    from raw_orders
    qualify row_number() over (
        partition by order_id
        order by updated_at desc, ingest_date desc
    ) = 1
)

select * from deduplicated
