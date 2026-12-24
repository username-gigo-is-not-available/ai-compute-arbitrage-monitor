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

-- One TDP per variant and census, whatever the marketplace or verification: hosts report it per machine and one card
-- varies (a 4090 24GB reports 150-600 W), so the variant takes the median (#53). A reported 0 is no value.
machines as (
    select
        *,
        percentile_disc(nullif(gpu_tdp_watts, 0), 0.5) over (
            partition by valid_from, gpu_model_name, gpu_memory_gb
        ) as variant_tdp_watts,
        -- For Clore.ai, which doesn't report TFLOPS (ADR-032).
        percentile_disc(nullif(tflops_per_gpu, 0), 0.5) over (
            partition by valid_from, gpu_model_name, gpu_memory_gb
        ) as variant_tflops_per_gpu
    from {{ ref('fct_machines') }}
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
        -- What running the GPU adds to the bill; the monthly access fee is paid whether it runs or not (ADR-025).
        {{ cost_usd_per_hr('m.variant_tdp_watts / 1000') }} as cost_per_gpu_usd_per_hr

    from machines as m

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

        any_value(variant_tdp_watts) as gpu_tdp_watts,
        coalesce(
            approx_quantiles(nullif(tflops_per_gpu, 0), 100)[offset(50)], any_value(variant_tflops_per_gpu)
        ) as tflops_per_gpu,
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
    (host_earnings_per_gpu_usd_per_hr - median_cost_per_gpu_usd_per_hr) / tflops_per_gpu as median_profit_per_tflop_usd
from earnings
