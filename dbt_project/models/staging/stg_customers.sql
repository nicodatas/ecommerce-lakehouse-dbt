with raw_customers as (
    select
        cast(customer_id as varchar) as customer_id,
        lower(trim(cast(email as varchar))) as email,
        trim(cast(country as varchar)) as country,
        trim(cast(city as varchar)) as city,
        lower(trim(cast(loyalty_tier as varchar))) as loyalty_tier,
        cast(signup_date as date) as signup_date,
        cast(updated_at as timestamp) as updated_at,
        cast(ingest_date as date) as ingest_date
    from {{ source('raw_ecommerce', 'customers') }}
),

deduplicated as (
    select *
    from raw_customers
    qualify row_number() over (
        partition by customer_id
        order by updated_at desc, ingest_date desc
    ) = 1
)

select * from deduplicated
