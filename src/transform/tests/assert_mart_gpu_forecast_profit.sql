-- mart_gpu_forecast's profits must be the latest census's profits in fct_gpu_variants_by_tier, after the marketplace's
-- fee (ADR-033), so the forecast and the other marts never disagree.

select
    f.marketplace,
    f.gpu_model_name,
    f.gpu_memory_gb,
    f.verification_flag,
    f.tariff_tier_skey,
    f.forecast_hour,
    f.profit_per_gpu_usd_per_hr,
    v.median_profit_per_gpu_usd_per_hr,
    f.expected_profit_per_gpu_usd_per_hr,
    v.expected_profit_per_gpu_usd_per_hr as fct_expected_profit_per_gpu_usd_per_hr
from {{ ref('mart_gpu_forecast') }} as f
left join {{ ref('fct_gpu_variants_by_tier') }} as v
    on
        v.marketplace = f.marketplace
        and v.gpu_model_name = f.gpu_model_name
        and v.gpu_memory_gb = f.gpu_memory_gb
        and v.verification_flag = f.verification_flag
        and v.tariff_tier_skey = f.tariff_tier_skey
        and v.valid_to = timestamp '9999-12-31'
where
    v.marketplace is null
    or abs(f.profit_per_gpu_usd_per_hr - v.median_profit_per_gpu_usd_per_hr) > 1e-9
    or f.expected_profit_per_gpu_usd_per_hr is distinct from v.expected_profit_per_gpu_usd_per_hr
    or f.taken_market_ask_per_gpu_usd_per_hr is distinct from v.taken_market_ask_per_gpu_usd_per_hr
    or abs(f.profit_per_gpu_usd_per_hr - (f.host_earnings_per_gpu_usd_per_hr - f.cost_per_gpu_usd_per_hr)) > 1e-9
