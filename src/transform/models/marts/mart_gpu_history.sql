{{ config(
    materialized = 'table',
    tags         = ['marts'],
    partition_by = {
        'field': 'census_date',
        'data_type': 'date',
        'granularity': 'day'
    },
    cluster_by   = ['gpu_model_name', 'gpu_memory_gb']
) }}

-- The past-facing pair of mart_gpu_forecast, at the same grain: GPU variant (model + memory) x hour x tariff tier
-- x marketplace x verification (#40). The census is daily (ADR-020), so each census's variants are shown at every
-- local hour of their census date, each tier only at the hours whose EVN window is the tier's window, with the
-- tariffs valid on that date.
with variants as (
    select
        *,
        valid_from as census_at,
        {{ evn_date('valid_from') }} as census_date
    from {{ ref('fct_gpu_variants_by_tier') }}
),

census_hours as (
    select distinct
        census_at,
        census_date,
        history_hour,
        {{ evn_day_of_week('history_hour') }} as day_of_week,
        {{ evn_hour('history_hour') }} as hour_of_day
    from variants
    cross join unnest(
        generate_timestamp_array(
            {{ evn_day_start('census_date') }},
            timestamp_sub(
                {{ evn_day_start('date_add(census_date, interval 1 day)') }},
                interval 1 hour
            ),
            interval 1 hour
        )
    ) as history_hour
)

select
    ch.census_at,
    ch.census_date,
    ch.history_hour,
    ch.day_of_week,
    ch.hour_of_day,
    v.tariff_window_type as scheduled_tariff_window_type,

    v.marketplace,
    v.gpu_architecture,
    v.gpu_model_name,
    v.gpu_memory_gb,
    v.verification_flag,
    v.gpu_tdp_watts,
    v.cpu_tdp_watts_per_gpu,
    v.gpu_min_watts,
    v.tflops_per_gpu,

    v.number_of_machines,
    v.total_number_of_machine_gpus,

    -- A widening gap between available and taken shows asks that are not selling.
    v.market_ask_per_gpu_usd_per_hr,
    v.available_market_ask_per_gpu_usd_per_hr,
    v.taken_market_ask_per_gpu_usd_per_hr,

    v.host_share,
    v.host_earnings_per_gpu_usd_per_hr,
    v.median_cost_per_gpu_usd_per_hr,
    v.median_profit_per_gpu_usd_per_hr,
    -- Profit per rented hour; a host earns it only while rented (ADR-030 amendment).
    v.pct_taken,
    v.median_profit_per_gpu_usd_per_hr * v.pct_taken / 100 as expected_profit_per_gpu_usd_per_hr,

    v.median_profit_per_tflop_usd,

    v.tariff_tier_skey,
    v.consumer_category,
    v.tariff_block_number,
    -- Like the forecast, the app walks the user's blocks with a running kWh total to say what they would have made.
    v.lower_bound_kwh,
    v.upper_bound_kwh

from variants as v
inner join census_hours as ch
    on ch.census_at = v.census_at
inner join {{ ref('dim_electricity_tariff_window_schedule') }} as ts
    on
        ts.day_of_week = ch.day_of_week
        and ts.hour = ch.hour_of_day
        and ts.tariff_window_type = v.tariff_window_type
        and ch.history_hour >= ts.valid_from
        and ch.history_hour < ts.valid_to
