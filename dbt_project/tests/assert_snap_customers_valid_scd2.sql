-- Fails if snap_customers violates SCD Type 2 invariants:
-- 1) Any customer_id does not have exactly 1 active row (dbt_valid_to is null),
-- 2) Any closed row has dbt_valid_from >= dbt_valid_to, or
-- 3) Any two versions for the same customer_id have overlapping validity intervals.
with active_counts as (
    select
        customer_id,
        count(*) filter (where dbt_valid_to is null) as active_row_count
    from {{ ref('snap_customers') }}
    group by customer_id
    having count(*) filter (where dbt_valid_to is null) != 1
),

invalid_bounds as (
    select
        customer_id,
        dbt_valid_from,
        dbt_valid_to
    from {{ ref('snap_customers') }}
    where
        dbt_valid_to is not null
        and dbt_valid_from >= dbt_valid_to
),

ordered_versions as (
    select
        customer_id,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (
            partition by customer_id
            order by dbt_valid_from
        ) as next_valid_from
    from {{ ref('snap_customers') }}
),

overlapping_intervals as (
    select
        customer_id,
        dbt_valid_from,
        dbt_valid_to
    from ordered_versions
    where
        next_valid_from is not null
        and (dbt_valid_to is null or dbt_valid_to > next_valid_from)
)

select
    customer_id,
    'active_count_mismatch' as violation_type
from active_counts
union all
select
    customer_id,
    'invalid_valid_bounds' as violation_type
from invalid_bounds
union all
select
    customer_id,
    'overlapping_validity_interval' as violation_type
from overlapping_intervals
