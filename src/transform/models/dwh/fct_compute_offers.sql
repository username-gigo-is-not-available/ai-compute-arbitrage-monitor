{{
    config(
        materialized     = 'incremental',
        unique_key       = ['machine_id', 'valid_from'],
        on_schema_change = 'append_new_columns',
        tags = ['vast_ai_offers'],
        partition_by     = {
                'field': 'valid_from',
                'data_type': 'timestamp',
                'granularity': 'day'
            },
        cluster_by       = ['gpu_model_name', 'machine_id'],
        post_hook        = "{{ close_old_versions() }}"
    )
}}

with latest_fct_date as (
    select coalesce(max(valid_from), timestamp '1900-01-01') as max_valid_from
    from (
        {% if is_incremental() %}
            select valid_from from {{ this }}
        {% else %}
            select timestamp '1900-01-01' as valid_from
        {% endif %}
    )
),

offers as (
    select * from {{ ref('int_vast_ai_machines') }}

    {% if is_incremental() %}
        where valid_from > (select max_valid_from from latest_fct_date)
    {% endif %}
),

revenue_and_power as (
    select
        *,
        total_price_usd_per_hr as revenue_usd_per_hr,
        gpu_tdp_watts * number_of_machine_gpus / 1000.0 as total_system_kwh_per_hr
    from offers
)

select
    -- One row per machine per census (ADR-020), as Vast.ai reported it; fct_compute_offers_by_tier prices it (ADR-031)
    machine_id,
    host_id,
    valid_from,
    valid_to,
    processed_at,

    country_code,
    verification_flag,
    number_of_available_gpus,
    reliability_score,

    gpu_architecture,
    gpu_model_name,
    number_of_machine_gpus,
    tflops_per_gpu,
    gpu_tdp_watts,
    gpu_memory_gb,
    gpu_max_cuda_version_supported,
    gpu_bandwidth_gbytes_per_sec,

    cpu_architecture,
    cpu_model_name,
    number_of_cpu_cores,
    cpu_clock_speed_ghz,

    ram_gb,
    disk_model_name,
    disk_space_gb,
    disk_bandwidth_gbytes_per_sec,

    pcie_generation,
    pcie_bandwidth_gbytes_per_sec,

    network_download_mbits_per_sec,
    network_upload_mbits_per_sec,
    network_download_cost_usd_per_gbit,
    network_upload_cost_usd_per_gbit,

    deep_learning_score,
    deep_learning_score_per_usd,

    gpu_price_usd_per_hr,
    minimum_bid_price_usd,
    storage_cost_usd_per_hr,
    revenue_usd_per_hr,
    revenue_usd_per_hr / number_of_machine_gpus as revenue_per_gpu_usd_per_hr,

    total_system_kwh_per_hr,
    total_system_tflops,
    total_system_kwh_per_hr / nullif(total_system_tflops, 0) as kwh_per_tflop

from revenue_and_power
