{{ config(
    materialized = 'table',
    tags         = ['marts']
) }}
-- The typical machine of each GPU variant (model + memory), once for all marts: one row per variant, census, tariff
-- tier and verification value, plus an 'all' row for every machine, since a median can't be split afterwards
-- (ADR-026 amendment). Every machine counts, available or taken. Values are per GPU, since machines differ in size.
with machines as (
    select
        *,
        profit_usd_per_hr / nullif(number_of_machine_gpus, 0) as profit_per_gpu_usd_per_hr,
        cost_usd_per_hr / nullif(number_of_machine_gpus, 0) as cost_per_gpu_usd_per_hr
    from {{ ref('fct_compute_offers') }}
),

-- Each machine counts in its own verification value and in 'all'.
verifications as (
    select
        m.*,
        verification
    from machines as m, unnest([m.verification_flag, 'all']) as verification
)

select
    valid_from,
    valid_to,

    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,

    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number,

    verification,

    count(*) as number_of_machines,
    sum(number_of_machine_gpus) as total_number_of_machine_gpus,

    -- Hosts report specs per machine and one card varies (a 4090 24GB reports 150-600 W), so the variant takes the
    -- median (#53). A reported 0 is no value; the machine still counts for price and profit.
    approx_quantiles(nullif(gpu_tdp_watts, 0), 100)[offset(50)] as gpu_tdp_watts,
    approx_quantiles(nullif(tflops_per_gpu, 0), 100)[offset(50)] as tflops_per_gpu,
    approx_quantiles(gpu_bandwidth_gbytes_per_sec, 100)[offset(50)] as gpu_bandwidth_gbytes_per_sec,
    approx_quantiles(gpu_max_cuda_version_supported, 100)[offset(50)] as gpu_max_cuda_version_supported,

    approx_quantiles(revenue_per_gpu_usd_per_hr, 100)[offset(50)] as market_ask_per_gpu_usd_per_hr,
    -- A partly rented machine counts in both: its available GPUs compete, its taken GPUs are paid that price (ADR-030).
    approx_quantiles(if(number_of_available_gpus > 0, revenue_per_gpu_usd_per_hr, null), 100)[offset(50)]
        as available_market_ask_per_gpu_usd_per_hr,
    approx_quantiles(
        if(number_of_available_gpus < number_of_machine_gpus, revenue_per_gpu_usd_per_hr, null), 100
    )[offset(50)] as taken_market_ask_per_gpu_usd_per_hr,

    approx_quantiles(cost_per_gpu_usd_per_hr, 100)[offset(50)] as median_cost_per_gpu_usd_per_hr,

    -- The median of each machine's profit, not median revenue minus median cost. The median is the typical machine;
    -- the average is pulled up by a few overpriced listings (a 4090 at $40/hr on 10-21).
    approx_quantiles(profit_per_gpu_usd_per_hr, 100)[offset(50)] as median_profit_per_gpu_usd_per_hr,
    avg(profit_per_gpu_usd_per_hr) as avg_profit_per_gpu_usd_per_hr,
    min(profit_per_gpu_usd_per_hr) as min_profit_per_gpu_usd_per_hr,
    max(profit_per_gpu_usd_per_hr) as max_profit_per_gpu_usd_per_hr,

    approx_quantiles(profit_per_tflop_usd, 100)[offset(50)] as median_profit_per_tflop_usd,
    avg(profit_per_tflop_usd) as avg_profit_per_tflop_usd,
    min(profit_per_tflop_usd) as min_profit_per_tflop_usd,
    max(profit_per_tflop_usd) as max_profit_per_tflop_usd,

    round(100.0 * countif(profit_usd_per_hr > 0) / count(*), 2) as pct_profitable

from verifications
group by
    valid_from,
    valid_to,
    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,
    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number,
    verification
