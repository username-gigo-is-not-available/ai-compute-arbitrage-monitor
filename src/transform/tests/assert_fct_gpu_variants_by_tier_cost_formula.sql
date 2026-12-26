-- Recompute fct_gpu_variants_by_tier's cost from its inputs (ADR-021, ADR-025, ADR-034).
--   kWh = (GPU TDP x GPU utilization + CPU TDP per GPU x CPU utilization) / 1000
--   cost = kWh x (tariff + distribution fee) x (1 + VAT) / USD->MKD rate
-- VAT applies to households only: a VAT-registered business reclaims it.
-- The kWh must be the same for every marketplace and verification value of a variant in a census.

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
        (gpu_tdp_watts * {{ var('gpu_utilization') }} + cpu_tdp_watts_per_gpu * {{ var('cpu_utilization') }}) / 1000
        * (tariff_value + distribution_fee) as energy_mkd_per_hr,
        min(kwh_per_gpu_per_hr) over (partition by valid_from, gpu_model_name, gpu_memory_gb) as lowest_kwh,
        max(kwh_per_gpu_per_hr) over (partition by valid_from, gpu_model_name, gpu_memory_gb) as highest_kwh
    from {{ ref('fct_gpu_variants_by_tier') }}
)

select *
from expected
where
    vat_rate != expected_vat_rate
    or lowest_kwh != highest_kwh
    or median_cost_per_gpu_usd_per_hr is null
    or median_cost_per_gpu_usd_per_hr <= 0
    or abs(
        median_cost_per_gpu_usd_per_hr
        - energy_mkd_per_hr * (1 + expected_vat_rate) / nullif(usd_to_mkd_rate, 0)
    ) > 1e-9
