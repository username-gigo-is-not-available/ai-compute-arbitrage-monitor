{{
    config(
        tags = ['gpu_specs']
    )
}}
-- Boards that share a name on the marketplaces (the SXM2 and PCIe version of a Tesla P100) can differ;
-- the lowest TDP is what the median host reports, so the lowest TFLOPS goes with it.
select
    gpu_model_name,
    gpu_memory_gb,
    min(tdp_watts) as tdp_watts,
    min(tflops) as tflops,
    snapshot_at
from {{ ref('stg_gpu_specs') }}
where gpu_memory_gb is not null
group by gpu_model_name, gpu_memory_gb, snapshot_at
