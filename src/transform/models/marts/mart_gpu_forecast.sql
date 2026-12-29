{{ config(
    materialized = 'table',
    tags         = ['marts'],
    cluster_by   = ['gpu_model_name', 'consumer_category']
) }}

-- A per-GPU grid of GPU model x future hour x tariff tier (ADR-021). It carries every consumer category and tariff
-- block, and no per-user input: the app picks the user's category, walks the blocks with a running total from
-- their billing-period consumption, and scales by their GPU count and ask price.
{% set forecast_days = var('forecast_days') %}


with hours_spine as (
    select
        forecast_hour,
        {{ evn_day_of_week('forecast_hour') }} as day_of_week,
        {{ evn_hour('forecast_hour') }} as hour
    from unnest(
        generate_timestamp_array(
            timestamp_trunc(current_timestamp(), hour),
            timestamp_add(
                timestamp_trunc(current_timestamp(), hour),
                interval {{ forecast_days }} day
            ),
            interval 1 hour
        )
    ) as forecast_hour
),


schedule as (
    select
        day_of_week,
        hour,
        tariff_window_type
    from {{ ref('dim_electricity_tariff_window_schedule') }}
    where valid_to = timestamp '9999-12-31'
),

spine_with_window as (
    select
        hs.forecast_hour,
        hs.day_of_week,
        hs.hour,
        s.tariff_window_type
    from hours_spine as hs
    inner join schedule as s
        on
            hs.day_of_week = s.day_of_week
            and hs.hour = s.hour
),


-- The latest census, priced with the tariffs and exchange rate of its day. New tariffs show up with the next census.
variants as (
    select *
    from {{ ref('fct_gpu_variants_by_tier') }}
    where valid_to = timestamp '9999-12-31'
)

select
    sw.forecast_hour,
    sw.day_of_week,
    sw.hour as hour_of_day,
    sw.tariff_window_type as scheduled_tariff_window_type,

    v.marketplace,
    v.gpu_model_name,
    v.gpu_tdp_watts,
    v.cpu_tdp_watts_per_gpu,
    v.gpu_min_watts,
    v.tflops_per_gpu,
    v.gpu_memory_gb,
    v.verification_flag,
    v.gpu_bandwidth_gbytes_per_sec,
    v.gpu_max_cuda_version_supported,

    v.kwh_per_gpu_per_hr,
    v.market_ask_per_gpu_usd_per_hr,
    v.taken_market_ask_per_gpu_usd_per_hr,
    v.host_share,
    v.host_earnings_per_gpu_usd_per_hr,
    v.median_cost_per_gpu_usd_per_hr as cost_per_gpu_usd_per_hr,
    -- Profit is at the market ask, per rented hour; expected profit is per hour, at the taken ask, with the share taken
    -- in the latest census (ADR-030 amendment). A user with their own ask uses host_share, the cost and pct_taken
    -- instead.
    v.pct_taken,
    v.median_profit_per_gpu_usd_per_hr as profit_per_gpu_usd_per_hr,
    v.expected_profit_per_gpu_usd_per_hr,

    v.tariff_tier_skey,
    v.consumer_category,
    v.tariff_block_number,
    v.lower_bound_kwh,
    v.upper_bound_kwh,
    v.tariff_value,
    v.distribution_fee,
    v.vat_rate,
    v.usd_to_mkd_rate

from spine_with_window as sw
inner join variants as v
    on v.tariff_window_type = sw.tariff_window_type
