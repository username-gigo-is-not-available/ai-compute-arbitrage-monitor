{{ config(
    tags         = ['cpu_specs'],
    materialized = 'table'
) }}
-- The TDP and cores of one CPU, from the latest fetch that lists it, like dim_gpu_specs. Join on the macro
-- cpu_key(cpu_model_name).
select
    cpu_key,
    tdp_watts,
    number_of_cores,
    snapshot_at
from {{ ref('int_cpu_specs') }}
qualify row_number() over (partition by cpu_key order by snapshot_at desc) = 1
