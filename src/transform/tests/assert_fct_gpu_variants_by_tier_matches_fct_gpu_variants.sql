-- The machine medians are written in two models: fct_gpu_variants for the forecast, fct_gpu_variants_by_tier for the
-- price marts (ADR-031 amendment). Every tier row must carry the same values as its variant row, or the forecast and
-- the profitability disagree.

select
    t.valid_from,
    t.gpu_model_name,
    t.gpu_memory_gb,
    t.verification_flag,
    t.tariff_tier_skey
from {{ ref('fct_gpu_variants_by_tier') }} as t
left join {{ ref('fct_gpu_variants') }} as v
    on
        t.valid_from = v.valid_from
        and t.gpu_model_name = v.gpu_model_name
        and t.gpu_memory_gb = v.gpu_memory_gb
        and t.verification_flag = v.verification_flag
where
    v.valid_from is null
    or t.gpu_architecture is distinct from v.gpu_architecture
    or t.number_of_machines != v.number_of_machines
    or t.total_number_of_machine_gpus != v.total_number_of_machine_gpus
    or t.number_of_available_gpus != v.number_of_available_gpus
    or t.pct_taken != v.pct_taken
    or t.gpu_tdp_watts is distinct from v.gpu_tdp_watts
    or t.tflops_per_gpu is distinct from v.tflops_per_gpu
    or t.market_ask_per_gpu_usd_per_hr is distinct from v.market_ask_per_gpu_usd_per_hr
    or t.available_market_ask_per_gpu_usd_per_hr is distinct from v.available_market_ask_per_gpu_usd_per_hr
    or t.taken_market_ask_per_gpu_usd_per_hr is distinct from v.taken_market_ask_per_gpu_usd_per_hr
