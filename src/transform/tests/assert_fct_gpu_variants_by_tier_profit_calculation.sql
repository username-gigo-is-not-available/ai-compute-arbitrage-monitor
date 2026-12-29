-- Verify that the profit columns of fct_gpu_variants_by_tier are internally consistent (ADR-021, ADR-033).
--   1. host share = the marketplace's share in dbt_project.yml
--   2. host earnings = market ask x host share
--   3. profit = host earnings - cost
--   4. profit per TFLOP = profit / TFLOPS
--   5. expected profit = (taken ask x host share - cost) x share taken, 0 when none are taken (ADR-030)
-- Floats are compared within 1e-9.

with expected as (
    select
        marketplace,
        valid_from,
        gpu_model_name,
        gpu_memory_gb,
        verification_flag,
        tariff_tier_skey,
        host_share,
        market_ask_per_gpu_usd_per_hr,
        host_earnings_per_gpu_usd_per_hr,
        median_cost_per_gpu_usd_per_hr,
        median_profit_per_gpu_usd_per_hr,
        median_profit_per_tflop_usd,
        taken_market_ask_per_gpu_usd_per_hr,
        pct_taken,
        expected_profit_per_gpu_usd_per_hr,
        tflops_per_gpu,
        if(
            marketplace = 'vast_ai', {{ var('vast_ai_host_share') }}, {{ var('clore_ai_host_share') }}
        ) as expected_host_share
    from {{ ref('fct_gpu_variants_by_tier') }}
)

select *
from expected
where
    host_share is distinct from expected_host_share
    or abs(host_earnings_per_gpu_usd_per_hr - market_ask_per_gpu_usd_per_hr * expected_host_share) > 1e-9
    or abs(
        median_profit_per_gpu_usd_per_hr - (host_earnings_per_gpu_usd_per_hr - median_cost_per_gpu_usd_per_hr)
    ) > 1e-9
    or abs(median_profit_per_tflop_usd - median_profit_per_gpu_usd_per_hr / tflops_per_gpu) > 1e-9
    or abs(
        expected_profit_per_gpu_usd_per_hr
        - if(
            pct_taken = 0,
            0,
            (taken_market_ask_per_gpu_usd_per_hr * expected_host_share - median_cost_per_gpu_usd_per_hr)
            * pct_taken / 100
        )
    ) > 1e-9
