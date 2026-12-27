-- mart_gpu_forecast's cost EXCLUDES the fixed monthly access fee (ADR-007, ADR-025).
-- The forecast answers "should I run my GPU this window?", where the access fee is paid either way.
-- We recompute the per-GPU cost from the forecast's own columns and assert it matches:
--   kWh = (GPU TDP x GPU utilization + CPU TDP per GPU x CPU utilization) / 1000 (ADR-034)
--   kWh x (tariff + distribution fee) x (1 + VAT, households only) / USD->MKD rate
-- If the access fee were included, or VAT misapplied, the recomputed value would differ.

with expected as (
    select
        gpu_model_name,
        forecast_hour,
        tariff_tier_skey,
        consumer_category,
        cost_per_gpu_usd_per_hr,
        (gpu_tdp_watts * {{ var('gpu_utilization') }} + cpu_tdp_watts_per_gpu * {{ var('cpu_utilization') }}) / 1000
        * (tariff_value + distribution_fee)
        * (1 + case when consumer_category = 'household' then {{ var('household_vat_rate') }} else 0 end)
        / nullif(usd_to_mkd_rate, 0) as expected_cost
    from {{ ref('mart_gpu_forecast') }}
)

select *
from expected
where abs(cost_per_gpu_usd_per_hr - expected_cost) > 1e-9
