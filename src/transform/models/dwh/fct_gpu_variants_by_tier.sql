{{ config(
    materialized = 'table',
    tags         = ['compute_offers']
) }}
-- The cost and profit of each GPU variant in fct_gpu_variants under every tariff tier (ADR-031). Built from the
-- machines, not from fct_gpu_variants: the median profit needs each machine's own profit, since median ask minus
-- median cost is a different number.
with machines_by_tier as (
    select
        o.gpu_model_name,
        o.gpu_memory_gb,
        o.verification_flag,
        t.*
    from {{ ref('fct_compute_offers_by_tier') }} as t
    inner join {{ ref('fct_compute_offers') }} as o
        on
            o.machine_id = t.machine_id
            and o.valid_from = t.valid_from
)

select
    valid_from,
    valid_to,

    gpu_model_name,
    gpu_memory_gb,
    verification_flag,

    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number,

    approx_quantiles(cost_per_gpu_usd_per_hr, 100)[offset(50)] as median_cost_per_gpu_usd_per_hr,

    -- The average would be pulled up by a few overpriced listings (a 4090 at $40/hr on 10-21).
    approx_quantiles(profit_per_gpu_usd_per_hr, 100)[offset(50)] as median_profit_per_gpu_usd_per_hr,

    approx_quantiles(profit_per_tflop_usd, 100)[offset(50)] as median_profit_per_tflop_usd,

    round(100.0 * countif(profit_usd_per_hr > 0) / count(*), 2) as pct_profitable

from machines_by_tier
group by
    valid_from,
    valid_to,
    gpu_model_name,
    gpu_memory_gb,
    verification_flag,
    tariff_tier_skey,
    consumer_category,
    tariff_window_type,
    tariff_block_number
