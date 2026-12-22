{{ config(
    materialized = 'table',
    tags         = ['marts'],
    partition_by = {
        'field': 'census_date',
        'data_type': 'date',
        'granularity': 'day'
    },
    cluster_by   = ['gpu_model_name', 'gpu_memory_gb']
) }}
-- The market of each GPU variant on each marketplace in each census, counting machines, not their overlapping offers
-- (ADR-020). The latest census is today's market; the rest is its history. The raw counts sit beside each share, so a
-- month or a year is sum / sum, not an average of daily shares. Nothing here depends on the tariff, so there is no
-- tier; prices and profit are in mart_gpu_profitability (ADR-026).
select
    {{ evn_date('valid_from') }} as census_date,

    marketplace,
    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb,

    count(*) as number_of_machines,
    countif(verification_flag = 'verified') as number_of_verified_machines,
    sum(number_of_machine_gpus) as total_number_of_machine_gpus,
    sum(number_of_available_gpus) as number_of_available_gpus,

    -- Null for Clore.ai, which doesn't verify hosts.
    round(
        100.0 * countif(verification_flag = 'verified') / nullif(countif(verification_flag != 'not_applicable'), 0), 2
    ) as pct_verified,
    -- Share of GPUs, not machines: a partly rented machine is only partly available (ADR-030).
    round(100.0 * sum(number_of_available_gpus) / nullif(sum(number_of_machine_gpus), 0), 2) as pct_available,

    -- Medians, like fct_gpu_variants_by_tier: a few odd hosts would pull an average.
    approx_quantiles(kwh_per_tflop, 100)[offset(50)] as median_kwh_per_tflop,
    approx_quantiles(reliability_score, 100)[offset(50)] as median_reliability_score

from {{ ref('fct_machines') }}
group by
    census_date,
    marketplace,
    gpu_architecture,
    gpu_model_name,
    gpu_memory_gb
