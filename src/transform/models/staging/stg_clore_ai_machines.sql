{{
    config(
        materialized = 'incremental',
        unique_key       = ['machine_id', 'snapshot_at'],
        on_schema_change = 'append_new_columns',
        tags = ['clore_ai_machines']
    )
}}

with source as (
    select *
    from {{ source('sources', 'clore_ai_machines') }}
),

renamed as (
    select
        cast(machine_id as int64) as machine_id,
        cast(host_id as int64) as host_id,
        cast(on_demand_price_usd_per_day as float64) as on_demand_price_usd_per_day,
        cast(on_demand_price_btc_per_day as float64) as on_demand_price_btc_per_day,
        cast(on_demand_price_clore_per_day as float64) as on_demand_price_clore_per_day,
        cast(on_demand_price_btc_in_usd_per_day as float64) as on_demand_price_btc_in_usd_per_day,
        cast(on_demand_price_clore_in_usd_per_day as float64) as on_demand_price_clore_in_usd_per_day,
        cast(spot_price_usd_per_day as float64) as spot_price_usd_per_day,
        cast(spot_price_btc_per_day as float64) as spot_price_btc_per_day,
        cast(spot_price_clore_per_day as float64) as spot_price_clore_per_day,
        cast(gpu_model_names as array<string>) as gpu_model_names,
        cast(gpu_memory_gb as float64) as gpu_memory_gb,
        cast(gpu_power_limits_watts as array<float64>) as gpu_power_limits_watts,
        cast(gpu_stock_power_limits_watts as array<float64>) as gpu_stock_power_limits_watts,
        cast(gpu_max_cuda_version_supported as string) as gpu_max_cuda_version_supported,
        cast(rented_flag as bool) as rented_flag,
        cast(number_of_available_gpus as int64) as number_of_available_gpus,
        cast(maximum_rental_hours as int64) as maximum_rental_hours,
        cast(motherboard_model_name as string) as motherboard_model_name,
        cast(cpu_model_name as string) as cpu_model_name,
        cast(cpu_cores_and_threads as string) as cpu_cores_and_threads,
        cast(ram_gb as float64) as ram_gb,
        cast(disk_model_name_and_space as string) as disk_model_name_and_space,
        cast(disk_bandwidth_mbytes_per_sec as float64) as disk_bandwidth_mbytes_per_sec,
        cast(pcie_generation as int64) as pcie_generation,
        cast(pcie_width as int64) as pcie_width,
        cast(network_download_mbits_per_sec as float64) as network_download_mbits_per_sec,
        cast(network_upload_mbits_per_sec as float64) as network_upload_mbits_per_sec,
        cast(country_code as string) as country_code,
        cast(reliability_score as float64) as reliability_score,
        cast(rating_average as float64) as rating_average,
        cast(number_of_ratings as int64) as number_of_ratings,

        {{ cast_utc('snapshot_at') }} as snapshot_at,
        {{ cast_utc('ingested_at') }} as ingested_at,
        {{ cast_utc('processed_at') }} as processed_at

    from source
)

select * from renamed

{% if is_incremental() %}
    where snapshot_at > (select max(snapshot_at) from {{ this }})
{% endif %}
