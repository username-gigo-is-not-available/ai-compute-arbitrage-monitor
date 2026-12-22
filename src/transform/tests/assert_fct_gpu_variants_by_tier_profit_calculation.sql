-- Verify that the profit columns of fct_gpu_variants_by_tier are internally consistent (ADR-021).
--   1. profit = market ask - cost
--   2. profit per TFLOP = profit / TFLOPS
-- Floats are compared within 1e-9.

select
    marketplace,
    valid_from,
    gpu_model_name,
    gpu_memory_gb,
    verification_flag,
    tariff_tier_skey,
    market_ask_per_gpu_usd_per_hr,
    median_cost_per_gpu_usd_per_hr,
    median_profit_per_gpu_usd_per_hr,
    median_profit_per_tflop_usd
from {{ ref('fct_gpu_variants_by_tier') }}
where
    abs(
        median_profit_per_gpu_usd_per_hr - (market_ask_per_gpu_usd_per_hr - median_cost_per_gpu_usd_per_hr)
    ) > 1e-9
    or abs(median_profit_per_tflop_usd - median_profit_per_gpu_usd_per_hr / tflops_per_gpu) > 1e-9
