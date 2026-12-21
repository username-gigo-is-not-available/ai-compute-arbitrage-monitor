{{ config(
    materialized = 'table',
    tags         = ['compute_offers']
) }}
-- The typical machine of each GPU variant (model + memory), with no tier: one row per variant, census and
-- verification. A host is always one verification value, so there is no row for all machines together (ADR-026
-- amendment). Every machine counts, available or taken. Values are per GPU, since machines differ in size. The forecast
-- reads it, since it prices with today's tariffs; the price marts read fct_gpu_variants_by_tier (ADR-031).
select
    valid_from,
    valid_to,

    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,

    verification_flag,

    count(*) as number_of_machines,
    sum(number_of_machine_gpus) as total_number_of_machine_gpus,
    sum(number_of_available_gpus) as number_of_available_gpus,
    -- How often a GPU of this variant is rented: the share taken in the census (ADR-030 amendment).
    round(100.0 * (1 - sum(number_of_available_gpus) / sum(number_of_machine_gpus)), 2) as pct_taken,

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
    )[offset(50)] as taken_market_ask_per_gpu_usd_per_hr

from {{ ref('fct_compute_offers') }}
group by
    valid_from,
    valid_to,
    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,
    verification_flag
