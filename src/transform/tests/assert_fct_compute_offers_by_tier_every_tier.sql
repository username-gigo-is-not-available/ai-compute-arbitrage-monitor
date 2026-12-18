-- Every machine row of fct_compute_offers is priced under every tariff tier in force at its census (ADR-031).
-- Starts from fct_compute_offers, so a census the inner joins dropped (no exchange rate or tariff that day) fails with
-- 0 tiers. Joining on valid_to as well catches a by-tier table that is older than its machine rows.
-- The expected tier count is NOT hardcoded: it is derived from dim_electricity_tariff_tiers as of each census, so EVN
-- tariff regime changes (new blocks / new tariff structure) need no manual update.

with row_counts as (
    select
        o.machine_id,
        o.valid_from,
        count(t.tariff_tier_skey) as tier_count
    from {{ ref('fct_compute_offers') }} as o
    left join {{ ref('fct_compute_offers_by_tier') }} as t
        on
            t.machine_id = o.machine_id
            and t.valid_from = o.valid_from
            and t.valid_to = o.valid_to
    group by o.machine_id, o.valid_from
)

-- Note: the outer row_counts.valid_from is passed QUALIFIED so the scalar subquery in the macro
-- correlates against the outer group's valid_from instead of shadowing over the inner tiers table.
select *
from row_counts
where
    tier_count = 0
    or tier_count != {{ expected_tariff_tier_count('row_counts.valid_from') }}
