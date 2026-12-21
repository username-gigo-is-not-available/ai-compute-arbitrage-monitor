{{ config(
    materialized = 'table',
    tags         = ['compute_offers']
) }}
-- The typical machine of each GPU variant under every tariff tier: one row per variant, census, verification and
-- tier, the medians of its machines in fct_compute_offers_by_tier (ADR-031). The price marts read only this. The
-- machine medians are the same for every tier, and the same as fct_gpu_variants', which the forecast reads.
select
    valid_from,
    valid_to,

    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,
    verification_flag,

    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number,
    lower_bound_kwh,
    upper_bound_kwh,

    count(*) as number_of_machines,
    sum(number_of_machine_gpus) as total_number_of_machine_gpus,
    sum(number_of_available_gpus) as number_of_available_gpus,
    -- How often a GPU of this variant is rented: the share taken in the census (ADR-030 amendment).
    round(100.0 * (1 - sum(number_of_available_gpus) / sum(number_of_machine_gpus)), 2) as pct_taken,

    -- A reported 0 is no value; the machine still counts for price and profit (#53).
    approx_quantiles(nullif(gpu_tdp_watts, 0), 100)[offset(50)] as gpu_tdp_watts,
    approx_quantiles(nullif(tflops_per_gpu, 0), 100)[offset(50)] as tflops_per_gpu,

    approx_quantiles(revenue_per_gpu_usd_per_hr, 100)[offset(50)] as market_ask_per_gpu_usd_per_hr,
    -- A partly rented machine counts in both: its available GPUs compete, its taken GPUs are paid that price (ADR-030).
    approx_quantiles(if(number_of_available_gpus > 0, revenue_per_gpu_usd_per_hr, null), 100)[offset(50)]
        as available_market_ask_per_gpu_usd_per_hr,
    approx_quantiles(
        if(number_of_available_gpus < number_of_machine_gpus, revenue_per_gpu_usd_per_hr, null), 100
    )[offset(50)] as taken_market_ask_per_gpu_usd_per_hr,

    approx_quantiles(cost_per_gpu_usd_per_hr, 100)[offset(50)] as median_cost_per_gpu_usd_per_hr,

    -- The median of each machine's profit, not median ask minus median cost. The average would be pulled up by a few
    -- overpriced listings (a 4090 at $40/hr on 10-21).
    approx_quantiles(profit_per_gpu_usd_per_hr, 100)[offset(50)] as median_profit_per_gpu_usd_per_hr,

    approx_quantiles(profit_per_tflop_usd, 100)[offset(50)] as median_profit_per_tflop_usd,

    round(100.0 * countif(profit_usd_per_hr > 0) / count(*), 2) as pct_profitable

from {{ ref('fct_compute_offers_by_tier') }}
group by
    valid_from,
    valid_to,
    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,
    verification_flag,
    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number,
    lower_bound_kwh,
    upper_bound_kwh
