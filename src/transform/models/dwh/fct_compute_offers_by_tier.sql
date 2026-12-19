{{ config(
    materialized = 'table',
    tags         = ['compute_offers'],
    partition_by = {
        'field': 'valid_from',
        'data_type': 'timestamp',
        'granularity': 'day'
    },
    cluster_by   = ['machine_id']
) }}
-- Each machine of each census priced under every tariff tier. Rebuilt in full on every run, so a corrected tariff or
-- exchange rate reprices past censuses too (ADR-031). valid_to, the GPU and the verification are the machine row's.
with exchange_rates as (
    select
        skey as exchange_rate_skey,
        value as usd_to_mkd_rate,
        valid_from,
        valid_to
    from {{ ref('dim_exchange_rates') }}
    where
        from_currency = 'USD'
        and to_currency = 'MKD'
),

-- The rates on the census day, not today's. A census without one is dropped here, and
-- assert_fct_compute_offers_by_tier_every_tier reports it.
joined as (
    select
        o.machine_id,
        o.valid_from,
        o.valid_to,

        o.gpu_model_name,
        o.gpu_memory_gb,
        o.verification_flag,

        o.number_of_machine_gpus,
        o.total_system_kwh_per_hr,
        o.total_system_tflops,
        o.revenue_usd_per_hr,

        er.exchange_rate_skey,
        er.usd_to_mkd_rate,

        r.tariff_tier_skey,
        r.consumer_category,
        r.tariff_type,
        r.tariff_metric,
        r.tariff_value,
        r.tariff_window_type,
        r.tariff_block_number,
        r.distribution_fee,
        r.vat_rate

    from {{ ref('fct_compute_offers') }} as o

    inner join exchange_rates as er
        on
            cast(o.valid_from as date) >= er.valid_from
            and cast(o.valid_from as date) < er.valid_to

    -- Tariff validity is a UTC instant (the start of EVN's local date, ADR-021), like the census time.
    inner join {{ ref('dim_electricity_tariff_rates') }} as r
        on
            o.valid_from >= r.valid_from
            and o.valid_from < r.valid_to
),

-- Cost is what running the GPU adds to the bill; the monthly access fee is paid whether it runs or not (ADR-025).
cost as (
    select
        *,
        {{ cost_usd_per_hr('total_system_kwh_per_hr') }} as cost_usd_per_hr
    from joined
),

profit as (
    select
        *,
        revenue_usd_per_hr - cost_usd_per_hr as profit_usd_per_hr
    from cost
)

select
    machine_id,
    valid_from,
    valid_to,

    gpu_model_name,
    gpu_memory_gb,
    verification_flag,

    tariff_tier_skey,
    consumer_category,
    tariff_type,
    tariff_metric,
    tariff_value,
    tariff_window_type,
    tariff_block_number,

    distribution_fee,
    vat_rate,

    exchange_rate_skey,
    usd_to_mkd_rate,

    cost_usd_per_hr,
    profit_usd_per_hr,
    cost_usd_per_hr / number_of_machine_gpus as cost_per_gpu_usd_per_hr,
    profit_usd_per_hr / number_of_machine_gpus as profit_per_gpu_usd_per_hr,
    cost_usd_per_hr / nullif(total_system_tflops, 0) as cost_per_tflop_usd,
    profit_usd_per_hr / nullif(total_system_tflops, 0) as profit_per_tflop_usd

from profit
