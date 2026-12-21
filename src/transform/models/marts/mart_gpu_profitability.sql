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
    v.gpu_architecture,
    v.gpu_model_name,
    v.gpu_memory_gb,
    t.tariff_tier_skey,
    t.consumer_category,
    t.tariff_window_type,
    t.tariff_block_number,
    v.verification_flag,

    v.tflops_per_gpu,
    v.gpu_tdp_watts,

    v.number_of_machines,

    v.market_ask_per_gpu_usd_per_hr,
    v.available_market_ask_per_gpu_usd_per_hr,
    v.taken_market_ask_per_gpu_usd_per_hr,

    t.median_cost_per_gpu_usd_per_hr,
    t.median_profit_per_gpu_usd_per_hr,
    t.median_profit_per_tflop_usd,
    t.pct_profitable,

    -- The profit above is per rented hour; a host earns it only while rented. The share of the variant's GPUs taken
    -- in the census stands in for how often a GPU is rented (ADR-030 amendment). An idle GPU is counted as 0.
    round(
        100.0 * (v.total_number_of_machine_gpus - v.number_of_available_gpus)
        / nullif(v.total_number_of_machine_gpus, 0), 2
    ) as pct_taken,
    t.median_profit_per_gpu_usd_per_hr
    * (v.total_number_of_machine_gpus - v.number_of_available_gpus)
    / nullif(v.total_number_of_machine_gpus, 0) as expected_profit_per_gpu_usd_per_hr,

    v.valid_from
from {{ ref('fct_gpu_variants') }} as v
inner join {{ ref('fct_gpu_variants_by_tier') }} as t
    on
        t.valid_from = v.valid_from
        and t.gpu_model_name = v.gpu_model_name
        and t.gpu_memory_gb = v.gpu_memory_gb
        and t.verification_flag = v.verification_flag
where v.valid_to = timestamp '9999-12-31'
