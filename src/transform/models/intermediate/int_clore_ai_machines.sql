{{
    config(
        tags = ['clore_ai_machines']
    )
}}

-- One row per Clore.ai machine per day, in the units and column names of int_vast_ai_machines; Silver has already given
-- the GPUs Vast.ai's names (ADR-032). A machine with different GPU models has no one price per GPU, so it is dropped,
-- as on Vast.ai (ADR-020).
with single_type_machines as (
    select
        *,
        gpu_model_names[safe_offset(0)] as gpu_model_name,
        array_length(gpu_model_names) as number_of_machine_gpus,
        -- The dollar price if the host takes dollars (98% do), else the coin price in dollars.
        coalesce(
            on_demand_price_usd_per_day, on_demand_price_clore_in_usd_per_day, on_demand_price_btc_in_usd_per_day
        ) as price_usd_per_day
    from {{ ref('stg_clore_ai_machines') }}
    where (select count(distinct name) from unnest(gpu_model_names) as name) = 1
),

transformed as (
    select
        'clore_ai' as marketplace,
        machine_id,
        host_id,

        price_usd_per_day / 24 as total_price_usd_per_hr,
        spot_price_usd_per_day / 24 as minimum_bid_price_usd,

        -- Clore doesn't report it; every card it lists is NVIDIA's.
        'nvidia' as gpu_architecture,
        gpu_model_name,
        cast({{ mb_to_gb(round_gpu_mb('gpu_memory_gb * 1024')) }} as int64) as gpu_memory_gb,
        -- The host's own power limit, not the card's TDP.
        (select avg(watts) from unnest(gpu_power_limits_watts) as watts) as gpu_tdp_watts,
        number_of_machine_gpus,
        safe_cast(gpu_max_cuda_version_supported as float64) as gpu_max_cuda_version_supported,

        motherboard_model_name,
        cpu_model_name,
        -- "48/96" is cores/threads; Vast.ai counts threads.
        safe_cast(split(cpu_cores_and_threads, '/')[safe_offset(1)] as int64) as number_of_cpu_cores,
        ram_gb,

        -- "PNY CS3040 1TB SSD 809.496GB"
        regexp_extract(disk_model_name_and_space, r'^(.*) [0-9.]+GB$') as disk_model_name,
        safe_cast(regexp_extract(disk_model_name_and_space, r'([0-9.]+)GB$') as float64) as disk_space_gb,
        {{ mb_to_gb('disk_bandwidth_mbytes_per_sec') }} as disk_bandwidth_gbytes_per_sec,

        pcie_generation,
        pcie_width,

        network_download_mbits_per_sec,
        network_upload_mbits_per_sec,

        reliability_score,
        rating_average,
        number_of_ratings,
        maximum_rental_hours,
        country_code,

        -- Clore doesn't rate its hosts.
        'not_applicable' as verification_flag,

        -- Without a count the machine is rented whole: all of its GPUs are available, or none.
        coalesce(number_of_available_gpus, if(rented_flag, 0, number_of_machine_gpus)) as number_of_available_gpus,

        snapshot_at as valid_from,
        cast('9999-12-31' as timestamp) as valid_to,
        processed_at

    from single_type_machines
)

select * from transformed
where
    gpu_tdp_watts > 0
    and total_price_usd_per_hr > 0
