with raw_payments as (
    select
        cast(payment_id as varchar) as payment_id,
        cast(order_id as varchar) as order_id,
        lower(trim(cast(payment_method as varchar))) as payment_method,
        lower(trim(cast(payment_status as varchar))) as payment_status,
        cast(amount_usd as decimal(12, 2)) as amount_usd,
        cast(paid_at as timestamp) as paid_at,
        cast(ingest_date as date) as ingest_date
    from {{ source('raw_ecommerce', 'payments') }}
),

deduplicated as (
    select *
    from raw_payments
    qualify row_number() over (
        partition by payment_id
        order by paid_at desc, ingest_date desc
    ) = 1
)

select * from deduplicated
