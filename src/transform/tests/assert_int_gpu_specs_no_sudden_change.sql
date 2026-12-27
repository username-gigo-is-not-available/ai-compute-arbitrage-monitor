{{ config(severity = 'warn') }}

-- A GPU's specs don't change: a TDP or TFLOPS more than 20% off the previous fetch is most likely a mistake in GPUArk's
-- list. Check it, and correct it in refine/seeds/gpu_specs.py if it's wrong.

with fetches as (
    select
        *,
        -- BigQuery can't partition by a float
        concat(gpu_model_name, ' ', gpu_memory_gb) as variant
    from {{ ref('int_gpu_specs') }}
),

specs as (
    select
        *,
        lag(tdp_watts) over (partition by variant order by snapshot_at) as previous_tdp_watts,
        lag(tflops) over (partition by variant order by snapshot_at) as previous_tflops
    from fetches
)

select *
from specs
where
    snapshot_at = (select max(snapshot_at) from {{ ref('int_gpu_specs') }})
    and (
        abs(tdp_watts - previous_tdp_watts) > 0.2 * previous_tdp_watts
        or abs(tflops - previous_tflops) > 0.2 * previous_tflops
    )
