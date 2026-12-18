-- Recompute fct_compute_offers_by_tier's cost from its inputs (ADR-021, ADR-025).
--   cost = kWh x (tariff + distribution fee) x (1 + VAT) / USD->MKD rate
-- VAT applies to households only: a VAT-registered business reclaims it.

with expected as (
    select
        t.machine_id,
        t.valid_from,
        t.tariff_tier_skey,
        t.consumer_category,
        t.vat_rate,
        t.cost_usd_per_hr,
        t.usd_to_mkd_rate,
        case when t.consumer_category = 'household' then {{ var('household_vat_rate') }} else 0 end
            as expected_vat_rate,
        o.total_system_kwh_per_hr * (t.tariff_value + t.distribution_fee) as energy_mkd_per_hr
    from {{ ref('fct_compute_offers_by_tier') }} as t
    inner join {{ ref('fct_compute_offers') }} as o
        on
            o.machine_id = t.machine_id
            and o.valid_from = t.valid_from
)

select *
from expected
where
    vat_rate != expected_vat_rate
    or abs(
        cost_usd_per_hr
        - energy_mkd_per_hr * (1 + expected_vat_rate) / nullif(usd_to_mkd_rate, 0)
    ) > 1e-9
