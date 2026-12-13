with raw_order_items as (
    select
        cast(order_item_id as varchar) as order_item_id,
        cast(order_id as varchar) as order_id,
        cast(product_id as varchar) as product_id,
        cast(quantity as integer) as quantity,
        cast(unit_price_usd as decimal(12, 2)) as unit_price_usd,
        cast(discount_usd as decimal(12, 2)) as discount_usd,
        cast(ingest_date as date) as ingest_date
    from {{ source('raw_ecommerce', 'order_items') }}
),

deduplicated as (
    select
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price_usd,
        discount_usd,
        cast(round((quantity * unit_price_usd) - discount_usd, 2) as decimal(12, 2)) as net_item_amount_usd,
        ingest_date
    from raw_order_items
    qualify row_number() over (
        partition by order_item_id
        order by ingest_date desc
    ) = 1
)

select * from deduplicated
