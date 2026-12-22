-- Recompute fct_gpu_variants_by_tier's cost from its inputs (ADR-021, ADR-025).
--   cost = kWh x (tariff + distribution fee) x (1 + VAT) / USD->MKD rate
-- VAT applies to households only: a VAT-registered business reclaims it.
-- The TDP must be the same for every marketplace and verification value of a variant in a census (ADR-031 amendment).

with expected as (
    select
        marketplace,
        valid_from,
        gpu_model_name,
        gpu_memory_gb,
        verification_flag,
        tariff_tier_skey,
        vat_rate,
        median_cost_per_gpu_usd_per_hr,
        usd_to_mkd_rate,
        case when consumer_category = 'household' then {{ var('household_vat_rate') }} else 0 end as expected_vat_rate,
        gpu_tdp_watts / 1000 * (tariff_value + distribution_fee) as energy_mkd_per_hr,
        min(gpu_tdp_watts) over (partition by valid_from, gpu_model_name, gpu_memory_gb) as lowest_tdp_watts,
        max(gpu_tdp_watts) over (partition by valid_from, gpu_model_name, gpu_memory_gb) as highest_tdp_watts
    from {{ ref('fct_gpu_variants_by_tier') }}
)

select *
from expected
where
    vat_rate != expected_vat_rate
    or lowest_tdp_watts != highest_tdp_watts
    or median_cost_per_gpu_usd_per_hr is null
    or median_cost_per_gpu_usd_per_hr <= 0
    or abs(
        median_cost_per_gpu_usd_per_hr
        - energy_mkd_per_hr * (1 + expected_vat_rate) / nullif(usd_to_mkd_rate, 0)
    ) > 1e-9
