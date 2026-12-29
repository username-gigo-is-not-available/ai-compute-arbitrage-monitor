{{ config(
    materialized = 'table',
    tags         = ['marts']
) }}
-- The typical machine of each GPU variant (model + memory) under every tariff tier: one row per marketplace, variant,
-- census, verification and tier. Values are per GPU, since machines differ in size, and every machine counts,
-- available or taken. Rebuilt in full on every run, so a corrected tariff or exchange rate reprices past censuses too
-- (ADR-031).
with exchange_rates as (
    select
        value as usd_to_mkd_rate,
        valid_from,
        valid_to
    from {{ ref('dim_exchange_rates') }}
    where
        from_currency = 'USD'
        and to_currency = 'MKD'
),

gpu_variants as (
    select distinct
        gpu_model_name,
        gpu_memory_gb
    from {{ ref('fct_machines') }}
),

-- The official TDP and TFLOPS (ADR-034), from the closest memory size GPUArk lists, since the sites can
-- report another one (140 GB for an H200).
gpu_specs as (
    select
        v.gpu_model_name,
        v.gpu_memory_gb,
        g.tdp_watts,
        g.tflops
    from gpu_variants as v
    inner join {{ ref('dim_gpu_specs') }} as g
        on g.gpu_model_name = v.gpu_model_name
    qualify row_number() over (
        partition by v.gpu_model_name, v.gpu_memory_gb
        order by abs(g.gpu_memory_gb - v.gpu_memory_gb), g.tdp_watts
    ) = 1
),

-- The GPUs of a machine share its CPUs. A machine whose CPU isn't in the list keeps its price and has no CPU watts.
machines_with_specs as (
    select
        m.*,
        g.tdp_watts as official_gpu_tdp_watts,
        g.tflops as official_tflops_per_gpu,
        c.tdp_watts
        -- CPUs in the machine: its threads over the threads of one CPU, two per core.
        * greatest(1, coalesce(round(m.number_of_cpu_cores / (2 * c.number_of_cores)), 1))
        / m.number_of_machine_gpus as cpu_tdp_watts_per_gpu
    from {{ ref('fct_machines') }} as m
    left join gpu_specs as g
        on
            g.gpu_model_name = m.gpu_model_name
            and g.gpu_memory_gb = m.gpu_memory_gb
    left join {{ ref('dim_cpu_specs') }} as c
        on c.cpu_key = {{ cpu_key('m.cpu_model_name') }}
),

-- One value per variant and census, whatever the marketplace or verification.
machines as (
    select
        *,
        percentile_disc(cpu_tdp_watts_per_gpu, 0.5) over (
            partition by valid_from, gpu_model_name, gpu_memory_gb
        ) as variant_cpu_tdp_watts_per_gpu,
        -- The lowest limit hosts commonly set, without the few odd ones.
        percentile_disc(gpu_tdp_watts, 0.1) over (
            partition by valid_from, gpu_model_name, gpu_memory_gb
        ) as variant_low_power_limit_watts
    from machines_with_specs
),

-- A variant without a GPU TDP or any known CPU can't be costed; assert_fct_machines_gpu_variants_have_tdp reports it.
powered as (
    select
        *,
        (
            official_gpu_tdp_watts * {{ var('gpu_utilization') }}
            + variant_cpu_tdp_watts_per_gpu * {{ var('cpu_utilization') }}
        ) / 1000 as kwh_per_gpu_per_hr
    from machines
    where
        official_gpu_tdp_watts is not null
        and variant_cpu_tdp_watts_per_gpu is not null
),

-- The rates on the census day, not today's. A census without one is dropped here, and
-- assert_fct_gpu_variants_by_tier_every_tier reports it. The machines are only needed for pct_profitable.
priced as (
    select
        m.*,

        r.tariff_tier_skey,
        r.consumer_category,
        r.tariff_window_type,
        r.tariff_block_number,
        r.lower_bound_kwh,
        r.upper_bound_kwh,
        r.tariff_value,
        r.distribution_fee,
        r.vat_rate,
        er.usd_to_mkd_rate,

        {{ host_share('m.marketplace') }} as host_share,
        -- What running the GPU and its share of the CPU adds to the bill; the monthly access fee is paid whether it
        -- runs or not (ADR-025).
        {{ cost_usd_per_hr('m.kwh_per_gpu_per_hr') }} as cost_per_gpu_usd_per_hr

    from powered as m

    inner join exchange_rates as er
        on
            cast(m.valid_from as date) >= er.valid_from
            and cast(m.valid_from as date) < er.valid_to

    -- Tariff validity is a UTC instant (the start of EVN's local date, ADR-021), like the census time.
    inner join {{ ref('dim_electricity_tariff_rates') }} as r
        on
            m.valid_from >= r.valid_from
            and m.valid_from < r.valid_to
),

variants as (
    select
        marketplace,
        valid_from,
        valid_to,

        gpu_architecture,
        gpu_model_name,
        gpu_memory_gb,
        verification_flag,

        tariff_tier_skey,
        consumer_category,
        tariff_window_type,
        tariff_block_number,
        lower_bound_kwh,
        upper_bound_kwh,
        tariff_value,
        distribution_fee,
        vat_rate,
        usd_to_mkd_rate,
        host_share,

        count(*) as number_of_machines,
        sum(number_of_machine_gpus) as total_number_of_machine_gpus,
        sum(number_of_available_gpus) as number_of_available_gpus,
        -- How often a GPU of this variant is rented: the share taken in the census (ADR-030 amendment).
        round(100.0 * (1 - sum(number_of_available_gpus) / sum(number_of_machine_gpus)), 2) as pct_taken,

        any_value(official_gpu_tdp_watts) as gpu_tdp_watts,
        any_value(variant_cpu_tdp_watts_per_gpu) as cpu_tdp_watts_per_gpu,
        any_value(least(variant_low_power_limit_watts, official_gpu_tdp_watts)) as gpu_min_watts,
        any_value(kwh_per_gpu_per_hr) as kwh_per_gpu_per_hr,
        any_value(official_tflops_per_gpu) as tflops_per_gpu,
        approx_quantiles(gpu_bandwidth_gbytes_per_sec, 100)[offset(50)] as gpu_bandwidth_gbytes_per_sec,
        approx_quantiles(gpu_max_cuda_version_supported, 100)[offset(50)] as gpu_max_cuda_version_supported,

        approx_quantiles(revenue_per_gpu_usd_per_hr, 100)[offset(50)] as market_ask_per_gpu_usd_per_hr,
        -- A partly rented machine counts in both: its available GPUs compete, its taken GPUs are paid that price
        -- (ADR-030).
        approx_quantiles(if(number_of_available_gpus > 0, revenue_per_gpu_usd_per_hr, null), 100)[offset(50)]
            as available_market_ask_per_gpu_usd_per_hr,
        approx_quantiles(
            if(number_of_available_gpus < number_of_machine_gpus, revenue_per_gpu_usd_per_hr, null), 100
        )[offset(50)] as taken_market_ask_per_gpu_usd_per_hr,

        any_value(cost_per_gpu_usd_per_hr) as median_cost_per_gpu_usd_per_hr,
        round(
            100.0 * countif(revenue_per_gpu_usd_per_hr * host_share > cost_per_gpu_usd_per_hr) / count(*), 2
        ) as pct_profitable

    from priced
    group by
        marketplace,
        valid_from,
        valid_to,
        gpu_architecture,
        gpu_model_name,
        gpu_memory_gb,
        verification_flag,
        tariff_tier_skey,
        consumer_category,
        tariff_window_type,
        tariff_block_number,
        lower_bound_kwh,
        upper_bound_kwh,
        tariff_value,
        distribution_fee,
        vat_rate,
        usd_to_mkd_rate,
        host_share
),

-- The ask is what the renter pays; the marketplace keeps its fee (ADR-033).
earnings as (
    select
        *,
        market_ask_per_gpu_usd_per_hr * host_share as host_earnings_per_gpu_usd_per_hr
    from variants
)

-- Every machine of the variant has the same share and cost, so the median profit is the median earnings minus the cost.
select
    *,
    host_earnings_per_gpu_usd_per_hr - median_cost_per_gpu_usd_per_hr as median_profit_per_gpu_usd_per_hr,
    (host_earnings_per_gpu_usd_per_hr - median_cost_per_gpu_usd_per_hr) / tflops_per_gpu as median_profit_per_tflop_usd,
    -- A host earns only while rented, so it takes the price of the taken machines, which is null when none are
    -- (ADR-030 amendment).
    if(
        pct_taken = 0,
        0,
        (taken_market_ask_per_gpu_usd_per_hr * host_share - median_cost_per_gpu_usd_per_hr) * pct_taken / 100
    ) as expected_profit_per_gpu_usd_per_hr
from earnings
