-- mart_gpu_forecast carries, for every hour, every GPU variant (model + memory) and verification value and every
-- current tariff tier whose window matches the hour (ADR-021). The app picks the user's consumer category and walks
-- the tariff blocks, so no tier may be dropped: a household high-tariff hour must carry all of its blocks, not just
-- block 1. Expected counts are derived from dim_electricity_tariff_tiers and from the mart's own GPU variants, not
-- hardcoded.
-- Missing hours are caught by assert_mart_gpu_forecast_horizon.

with row_counts as (
    select
        marketplace,
        gpu_model_name,
        gpu_memory_gb,
        verification_flag,
        forecast_hour,
        scheduled_tariff_window_type,
        count(*) as tier_count
    from {{ ref('mart_gpu_forecast') }}
    group by
        marketplace, gpu_model_name, gpu_memory_gb, verification_flag, forecast_hour, scheduled_tariff_window_type
),

expected_tiers as (
    select
        tariff_window_type,
        count(*) as expected_tier_count
    from {{ ref('dim_electricity_tariff_tiers') }}
    where valid_to = timestamp '9999-12-31'
    group by tariff_window_type
),

tier_mismatches as (
    select
        r.marketplace,
        r.gpu_model_name,
        r.gpu_memory_gb,
        r.verification_flag,
        r.forecast_hour,
        'tier count' as failure,
        r.tier_count as actual_count,
        e.expected_tier_count as expected_count
    from row_counts as r
    left join expected_tiers as e
        on e.tariff_window_type = r.scheduled_tariff_window_type
    where
        e.expected_tier_count is null
        or r.tier_count != e.expected_tier_count
),

expected_variants as (
    select
        count(
            distinct format('%s %s %d %s', marketplace, gpu_model_name, gpu_memory_gb, verification_flag)
        ) as expected_count
    from row_counts
),

model_mismatches as (
    select
        cast(null as string) as marketplace,
        cast(null as string) as gpu_model_name,
        cast(null as int64) as gpu_memory_gb,
        cast(null as string) as verification_flag,
        r.forecast_hour,
        'gpu variant and verification count' as failure,
        count(*) as actual_count,
        any_value(e.expected_count) as expected_count
    from row_counts as r
    cross join expected_variants as e
    group by r.forecast_hour
    having count(*) != any_value(e.expected_count)
)

select * from tier_mismatches
union all
select * from model_mismatches
