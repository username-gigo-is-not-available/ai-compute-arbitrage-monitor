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


-- The variant's specs and ask in the latest census. They are the same under every tariff tier, so any tier's row
-- will do; the tiers priced below are the ones in force now, which may be newer than the census.
gpu_variants as (
    select
        gpu_model_name,
        gpu_memory_gb,
        any_value(gpu_tdp_watts) as gpu_tdp_watts,
        any_value(tflops_per_gpu) as tflops_per_gpu,
        any_value(gpu_bandwidth_gbytes_per_sec) as gpu_bandwidth_gbytes_per_sec,
        any_value(gpu_max_cuda_version_supported) as gpu_max_cuda_version_supported,
        any_value(market_ask_per_gpu_usd_per_hr) as market_ask_per_gpu_usd_per_hr
    from {{ ref('int_gpu_variants') }}
    where
        valid_to = timestamp '9999-12-31'
        and verification = 'all'
    group by gpu_model_name, gpu_memory_gb
),


-- The rates in force now. Block bounds are for a 30-day billing period; the app scales them (ADR-021).
tariff_rates as (
    select *
    from {{ ref('int_electricity_tariff_rates') }}
    where valid_to = timestamp '9999-12-31'
),


exchange_rate as (
    select value as usd_to_mkd_rate
    from {{ ref('dim_exchange_rates') }}
    where
        from_currency = 'USD'
        and to_currency = 'MKD'
    qualify row_number() over (order by valid_from desc) = 1
),


combined as (
    select
        sw.forecast_hour,
        sw.day_of_week,
        sw.hour,
        sw.tariff_window_type,
        gv.gpu_model_name,
        gv.gpu_tdp_watts,
        gv.tflops_per_gpu,
        gv.gpu_memory_gb,
        gv.gpu_bandwidth_gbytes_per_sec,
        gv.gpu_max_cuda_version_supported,
        gv.market_ask_per_gpu_usd_per_hr,
        tr.tariff_tier_skey,
        tr.consumer_category,
        tr.tariff_value,
        tr.tariff_block_number,
        tr.lower_bound_kwh,
        tr.upper_bound_kwh,
        tr.distribution_fee,
        tr.vat_rate,
        er.usd_to_mkd_rate
    from spine_with_window as sw
    cross join gpu_variants as gv
    inner join tariff_rates as tr
        on tr.tariff_window_type = sw.tariff_window_type
    cross join exchange_rate as er
),


-- Electricity only: the access fee is paid whether or not the GPU runs (ADR-007, ADR-025).
metrics as (
    select
        *,
        gpu_tdp_watts / 1000.0 as kwh_per_gpu_per_hr,
        {{ cost_usd_per_hr('gpu_tdp_watts / 1000.0') }} as cost_per_gpu_usd_per_hr
    from combined
)

select
    forecast_hour,
    day_of_week,
    hour as hour_of_day,
    tariff_window_type as scheduled_tariff_window_type,

    gpu_model_name,
    gpu_tdp_watts,
    tflops_per_gpu,
    gpu_memory_gb,
    gpu_bandwidth_gbytes_per_sec,
    gpu_max_cuda_version_supported,

    kwh_per_gpu_per_hr,
    market_ask_per_gpu_usd_per_hr,
    cost_per_gpu_usd_per_hr,
    market_ask_per_gpu_usd_per_hr - cost_per_gpu_usd_per_hr as profit_per_gpu_usd_per_hr,
    cost_per_gpu_usd_per_hr / nullif(tflops_per_gpu, 0) as cost_per_tflop_usd,
    (market_ask_per_gpu_usd_per_hr - cost_per_gpu_usd_per_hr)
    / nullif(tflops_per_gpu, 0) as profit_per_tflop_usd,

    tariff_tier_skey,
    consumer_category,
    tariff_block_number,
    lower_bound_kwh,
    upper_bound_kwh,
    tariff_value,
    distribution_fee,
    vat_rate,
    usd_to_mkd_rate

from metrics
