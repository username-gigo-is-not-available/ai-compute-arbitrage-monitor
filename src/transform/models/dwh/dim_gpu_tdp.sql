{{ config(
    tags         = ['gpu_tdp'],
    materialized = 'table'
) }}
-- The TDP of every NVIDIA GPU, from the latest fetch: a corrected value then reprices past censuses too (ADR-031).
select
    gpu_model_name,
    gpu_memory_gb,
    tdp_watts,
    snapshot_at
from {{ ref('int_gpu_tdp') }}
where snapshot_at = (select max(snapshot_at) from {{ ref('int_gpu_tdp') }})
