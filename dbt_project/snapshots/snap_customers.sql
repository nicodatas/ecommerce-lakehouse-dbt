{% snapshot snap_customers %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='check',
        check_cols=['email', 'country', 'city', 'loyalty_tier'],
    )
}}

select
    customer_id,
    email,
    country,
    city,
    loyalty_tier,
    signup_date,
    updated_at
from {{ ref('stg_customers') }}

{% endsnapshot %}
