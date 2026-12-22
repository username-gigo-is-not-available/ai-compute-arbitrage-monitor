{{
    config(
        materialized     = 'incremental',
        unique_key       = ['marketplace', 'machine_id', 'valid_from'],
        on_schema_change = 'append_new_columns',
        tags = ['marts'],
        partition_by     = {
                'field': 'valid_from',
                'data_type': 'timestamp',
                'granularity': 'day'
            },
        cluster_by       = ['gpu_model_name', 'machine_id'],
        post_hook        = "{{ close_old_versions('marketplace') }}"
    )
}}

-- One row per machine per census, from either marketplace, as the site reported it (ADR-020, ADR-032);
-- fct_gpu_variants_by_tier prices it (ADR-031). A column only one site reports is null for the other.
with both_marketplaces as (
    select * from {{ ref('int_vast_ai_machines') }}
    full outer union all by name
    select * from {{ ref('int_clore_ai_machines') }}
),

{% if is_incremental() %}
    loaded as (
        select
            marketplace,
            max(valid_from) as latest_valid_from
        from {{ this }}
        group by marketplace
    ),
{% endif %}

-- Only the censuses newer than the marketplace's own latest one, so a day one site missed doesn't hold back the other.
new_machines as (
    select m.*
    from both_marketplaces as m

    {% if is_incremental() %}
        left join loaded
            on loaded.marketplace = m.marketplace
        where loaded.latest_valid_from is null or m.valid_from > loaded.latest_valid_from
    {% endif %}
),

revenue_and_power as (
    select
        *,
        total_price_usd_per_hr as revenue_usd_per_hr,
        gpu_tdp_watts * number_of_machine_gpus / 1000.0 as total_system_kwh_per_hr
    from new_machines
)

select
    marketplace,
    machine_id,
    host_id,
    valid_from,
    valid_to,
    processed_at,

    country_code,
    verification_flag,
    number_of_available_gpus,
    reliability_score,
    rating_average,
    number_of_ratings,
    maximum_rental_hours,

    gpu_architecture,
    gpu_model_name,
    number_of_machine_gpus,
    tflops_per_gpu,
    gpu_tdp_watts,
    gpu_memory_gb,
    gpu_max_cuda_version_supported,
    gpu_bandwidth_gbytes_per_sec,

    motherboard_model_name,
    cpu_architecture,
    cpu_model_name,
    number_of_cpu_cores,
    cpu_clock_speed_ghz,

    ram_gb,
    disk_model_name,
    disk_space_gb,
    disk_bandwidth_gbytes_per_sec,

    pcie_generation,
    pcie_width,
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
