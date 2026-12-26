{{ config(
    materialized = 'incremental',
    on_schema_change = 'append_new_columns',
    unique_key = ['gpuark_model_name', 'snapshot_at'],
    tags = ['gpu_specs']
) }}

with source as (
    select *
    from {{ source('seeds', 'gpu_specs') }}
),

renamed as (
    select
        cast(gpu_model_name as string) as gpu_model_name,
        cast(gpuark_model_name as string) as gpuark_model_name,
        cast(gpu_memory_gb as float64) as gpu_memory_gb,
        cast(tdp_watts as float64) as tdp_watts,
        cast(tflops as float64) as tflops,
        {{ cast_utc('snapshot_at') }} as snapshot_at,
        {{ cast_utc('ingested_at') }} as ingested_at,
        {{ cast_utc('processed_at') }} as processed_at
    from source
)

select * from renamed

{% if is_incremental() %}
    where snapshot_at > (select max(snapshot_at) from {{ this }})
{% endif %}
