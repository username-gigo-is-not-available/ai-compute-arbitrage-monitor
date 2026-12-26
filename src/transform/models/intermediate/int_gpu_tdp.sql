{{
    config(
        tags = ['gpu_tdp']
    )
}}
-- Boards that share a name on the marketplaces (the SXM2 and PCIe version of a Tesla P100) can have different TDPs;
-- the lowest is what the median host reports.
select
    gpu_model_name,
    gpu_memory_gb,
    min(tdp_watts) as tdp_watts,
    snapshot_at
from {{ ref('stg_gpu_tdp') }}
where gpu_memory_gb is not null
group by gpu_model_name, gpu_memory_gb, snapshot_at
