-- Every GPU variant of fct_machines with a GPU TDP and a known CPU (ADR-034) is priced under every tariff tier in
-- force at its census (ADR-031).
-- Starts from fct_machines, so a census the inner joins dropped (no exchange rate or tariff that day) fails with
-- 0 tiers. Joining on valid_to as well catches a by-tier table that is older than its machine rows.
-- The expected tier count is NOT hardcoded: it is derived from dim_electricity_tariff_tiers as of each census, so EVN
-- tariff regime changes (new blocks / new tariff structure) need no manual update.

with variants_with_tdp as (
    select distinct
        m.valid_from,
        m.gpu_model_name,
        m.gpu_memory_gb
    from {{ ref('fct_machines') }} as m
    inner join {{ ref('gpu_tdp') }} as g
        on
            g.gpu_model_name = m.gpu_model_name
            and g.gpu_memory_gb = m.gpu_memory_gb
    inner join {{ ref('cpu_tdp') }} as c
        on c.cpu_model_name = m.cpu_model_name
),

variants as (
    select distinct
        m.marketplace,
        m.valid_from,
        m.valid_to,
        m.gpu_model_name,
        m.gpu_memory_gb,
        m.verification_flag
    from {{ ref('fct_machines') }} as m
    inner join variants_with_tdp as v
        on
            v.valid_from = m.valid_from
            and v.gpu_model_name = m.gpu_model_name
            and v.gpu_memory_gb = m.gpu_memory_gb
),

row_counts as (
    select
        v.marketplace,
        v.valid_from,
        v.gpu_model_name,
        v.gpu_memory_gb,
        v.verification_flag,
        count(t.tariff_tier_skey) as tier_count
    from variants as v
    left join {{ ref('fct_gpu_variants_by_tier') }} as t
        on
            t.marketplace = v.marketplace
            and t.valid_from = v.valid_from
            and t.valid_to = v.valid_to
            and t.gpu_model_name = v.gpu_model_name
            and t.gpu_memory_gb = v.gpu_memory_gb
            and t.verification_flag = v.verification_flag
    group by v.marketplace, v.valid_from, v.gpu_model_name, v.gpu_memory_gb, v.verification_flag
)

-- Note: the outer row_counts.valid_from is passed QUALIFIED so the scalar subquery in the macro
-- correlates against the outer group's valid_from instead of shadowing over the inner tiers table.
select *
from row_counts
where
    tier_count = 0
    or tier_count != {{ expected_tariff_tier_count('row_counts.valid_from') }}
