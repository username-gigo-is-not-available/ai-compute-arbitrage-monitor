{{ config(
    materialized = 'table',
    tags         = ['compute_offers']
) }}
-- The cost and profit of each GPU variant under every tariff tier: the medians of its machines in
-- fct_compute_offers_by_tier (ADR-031).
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

    -- The median of each machine's profit, not median ask minus median cost. The average would be pulled up by a few
    -- overpriced listings (a 4090 at $40/hr on 10-21).
    approx_quantiles(profit_per_gpu_usd_per_hr, 100)[offset(50)] as median_profit_per_gpu_usd_per_hr,

    approx_quantiles(profit_per_tflop_usd, 100)[offset(50)] as median_profit_per_tflop_usd,

    round(100.0 * countif(profit_usd_per_hr > 0) / count(*), 2) as pct_profitable

from {{ ref('fct_compute_offers_by_tier') }}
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
