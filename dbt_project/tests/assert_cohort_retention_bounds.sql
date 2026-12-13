-- Fails if mart_monthly_cohorts has duplicate (cohort_month, cohort_index) keys
-- or out-of-range retention percentages / active customer counts.
with duplicate_keys as (
    select
        cohort_month,
        cohort_index,
        'duplicate_cohort_key' as violation_type
    from {{ ref('mart_monthly_cohorts') }}
    group by cohort_month, cohort_index
    having count(*) > 1
),

out_of_bounds as (
    select
        cohort_month,
        cohort_index,
        'invalid_retention_bounds' as violation_type
    from {{ ref('mart_monthly_cohorts') }}
    where
        cohort_index < 0
        or retention_rate_pct < 0
        or retention_rate_pct > 100
        or active_customers > cohort_size
)

select * from duplicate_keys
union all
select * from out_of_bounds
