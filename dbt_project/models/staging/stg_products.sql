with raw_products as (
    select
        cast(product_id as varchar) as product_id,
        trim(cast(sku as varchar)) as sku,
        trim(cast(product_name as varchar)) as product_name,
        trim(cast(category as varchar)) as category,
        cast(unit_price_usd as decimal(12, 2)) as unit_price_usd,
        cast(unit_cost_usd as decimal(12, 2)) as unit_cost_usd,
        cast(updated_at as timestamp) as updated_at,
        cast(ingest_date as date) as ingest_date
    from {{ source('raw_ecommerce', 'products') }}
),

deduplicated as (
    select *
    from raw_products
    qualify row_number() over (
        partition by product_id
        order by updated_at desc, ingest_date desc
    ) = 1
)

select * from deduplicated
