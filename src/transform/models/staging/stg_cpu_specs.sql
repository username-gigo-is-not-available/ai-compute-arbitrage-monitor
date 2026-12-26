{{ config(
    materialized = 'incremental',
    on_schema_change = 'append_new_columns',
    unique_key = ['list_name', 'cpu_model_name', 'snapshot_at'],
    tags = ['cpu_specs']
) }}

with source as (
    select *
    from {{ source('seeds', 'cpu_specs') }}
),

renamed as (
    select
        cast(list_name as string) as list_name,
        cast(cpu_model_name as string) as cpu_model_name,
        cast(tdp_watts as float64) as tdp_watts,
        cast(number_of_cores as int64) as number_of_cores,
        {{ cast_utc('snapshot_at') }} as snapshot_at,
        {{ cast_utc('ingested_at') }} as ingested_at,
        {{ cast_utc('processed_at') }} as processed_at
    from source
)

select * from renamed

{% if is_incremental() %}
    where snapshot_at > (select max(snapshot_at) from {{ this }})
{% endif %}
