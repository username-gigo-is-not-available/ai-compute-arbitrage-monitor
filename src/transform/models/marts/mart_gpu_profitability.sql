{{ config(
    materialized = 'table',
    tags         = ['marts'],
    cluster_by   = ['gpu_architecture', 'gpu_model_name']
) }}
-- Which GPU is worth hosting: the typical machine of each variant, not its best listing, since the best is often an
-- unsold overpriced ask (a 4090 at $40/hr on 10-21). Available and taken machines both count; each verification
-- value has its own rows, since a new host starts unverified. Ranking is left to the reader (the API), with
-- number_of_machines to judge how solid each median is.
select
    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,
    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number,
    verification_flag,

    tflops_per_gpu,
    gpu_tdp_watts,

    number_of_machines,

    market_ask_per_gpu_usd_per_hr,
    available_market_ask_per_gpu_usd_per_hr,
    taken_market_ask_per_gpu_usd_per_hr,

    median_cost_per_gpu_usd_per_hr,
    median_profit_per_gpu_usd_per_hr,
    median_profit_per_tflop_usd,
    pct_profitable,

    -- The profit above is per rented hour; a host earns it only while rented. The share of the variant's GPUs taken
    -- in the census stands in for how often a GPU is rented (ADR-030 amendment). An idle GPU is counted as 0.
    round(
        100.0 * (total_number_of_machine_gpus - number_of_available_gpus)
        / nullif(total_number_of_machine_gpus, 0), 2
    ) as pct_taken,
    median_profit_per_gpu_usd_per_hr
    * (total_number_of_machine_gpus - number_of_available_gpus)
    / nullif(total_number_of_machine_gpus, 0) as expected_profit_per_gpu_usd_per_hr,

    valid_from
from {{ ref('fct_gpu_variants_by_tier') }}
where valid_to = timestamp '9999-12-31'
