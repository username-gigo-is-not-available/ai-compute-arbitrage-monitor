{{ config(
    tags         = ['gpu_specs'],
    materialized = 'table'
) }}
-- The TDP and TFLOPS of every NVIDIA GPU, from the latest fetch:
-- a corrected value then reprices past censuses too (ADR-031).
select
    gpu_model_name,
    gpu_memory_gb,
    tdp_watts,
    tflops,
    snapshot_at
from {{ ref('int_gpu_specs') }}
where snapshot_at = (select max(snapshot_at) from {{ ref('int_gpu_specs') }})
