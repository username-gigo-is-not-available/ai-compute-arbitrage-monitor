-- Verify that the derived cost/profit metrics in fct_compute_offers_by_tier are internally consistent (ADR-021).
--   1. profit = revenue_usd_per_hr - cost
--   2. cost per TFLOP = cost / total_system_tflops
--   3. profit per TFLOP = profit / total_system_tflops
--   4. cost and profit per GPU = cost and profit / number_of_machine_gpus
--   5. cost > 0 (electricity cost is always positive)
-- Floats are compared within 1e-9.

with invariant_check as (
    select
        t.machine_id,
        t.valid_from,
        t.tariff_tier_skey,
        o.revenue_usd_per_hr,
        o.total_system_tflops,
        o.number_of_machine_gpus,
        t.cost_usd_per_hr,
        t.profit_usd_per_hr,
        t.cost_per_gpu_usd_per_hr,
        t.profit_per_gpu_usd_per_hr,
        t.cost_per_tflop_usd,
        t.profit_per_tflop_usd
    from {{ ref('fct_compute_offers_by_tier') }} as t
    inner join {{ ref('fct_compute_offers') }} as o
        on
            o.machine_id = t.machine_id
            and o.valid_from = t.valid_from
)

select *
from invariant_check
where
    abs(profit_usd_per_hr - (revenue_usd_per_hr - cost_usd_per_hr)) > 1e-9
    or abs(cost_per_tflop_usd - (cost_usd_per_hr / nullif(total_system_tflops, 0))) > 1e-9
    or abs(profit_per_tflop_usd - (profit_usd_per_hr / nullif(total_system_tflops, 0))) > 1e-9
    or abs(cost_per_gpu_usd_per_hr - (cost_usd_per_hr / number_of_machine_gpus)) > 1e-9
    or abs(profit_per_gpu_usd_per_hr - (profit_usd_per_hr / number_of_machine_gpus)) > 1e-9
    or cost_usd_per_hr <= 0
