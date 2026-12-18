{{ config(
    materialized = 'table',
    tags         = ['compute_offers']
) }}
-- The typical machine of each GPU variant (model + memory), once for every mart that shows prices: one row per
-- variant, census, tariff tier and verification. A host is always one verification value, so there is no row for
-- all machines together (ADR-026 amendment). Every machine counts, available or taken. Values are per GPU, since
-- machines differ in size.
with machines_by_tier as (
    select
        o.*,
        t.tariff_tier_skey,
        t.consumer_category,
        t.tariff_window_type,
        t.tariff_block_number,
        t.cost_per_gpu_usd_per_hr,
        t.profit_usd_per_hr,
        t.profit_per_gpu_usd_per_hr,
        t.profit_per_tflop_usd
    from {{ ref('fct_compute_offers') }} as o
    inner join {{ ref('fct_compute_offers_by_tier') }} as t
        on
            t.machine_id = o.machine_id
            and t.valid_from = o.valid_from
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

    verification_flag,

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

    -- The median of each machine's profit, not median revenue minus median cost. The average would be pulled
    -- up by a few overpriced listings (a 4090 at $40/hr on 10-21).
    approx_quantiles(profit_per_gpu_usd_per_hr, 100)[offset(50)] as median_profit_per_gpu_usd_per_hr,

    approx_quantiles(profit_per_tflop_usd, 100)[offset(50)] as median_profit_per_tflop_usd,

    round(100.0 * countif(profit_usd_per_hr > 0) / count(*), 2) as pct_profitable

from machines_by_tier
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
    verification_flag
