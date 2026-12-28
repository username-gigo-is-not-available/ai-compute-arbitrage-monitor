{{ config(
    tags         = ['gpu_specs'],
    materialized = 'table'
) }}
-- The TDP and TFLOPS of every NVIDIA GPU, from the latest fetch that lists it: a corrected value reprices past censuses
-- too (ADR-031), and a card GPUArk drops keeps its last one (ADR-034).
select
    gpu_model_name,
    gpu_memory_gb,
    tdp_watts,
    tflops,
    snapshot_at
from {{ ref('int_gpu_specs') }}
qualify row_number() over (
    -- BigQuery can't partition by a float
    partition by concat(gpu_model_name, ' ', gpu_memory_gb)
    order by snapshot_at desc
) = 1
