{{ config(severity = 'warn') }}

-- A GPU variant GPUArk doesn't list, or whose machines all have a CPU CodeCarbon doesn't list, can't be costed and is
-- left out of fct_gpu_variants_by_tier (ADR-034). This warns with the ones in the latest census. If the list has it
-- under another name, add a rule in refine/seeds/gpu_specs.py or the macro cpu_key.

with known_gpus as (
    select distinct gpu_model_name
    from {{ ref('dim_gpu_specs') }}
)

select
    m.gpu_model_name,
    m.gpu_memory_gb,
    count(*) as number_of_machines,
    countif(g.gpu_model_name is not null) as machines_with_known_gpu,
    countif(c.cpu_key is not null) as machines_with_known_cpu
from {{ ref('fct_machines') }} as m
left join known_gpus as g
    on g.gpu_model_name = m.gpu_model_name
left join {{ ref('dim_cpu_specs') }} as c
    on c.cpu_key = {{ cpu_key('m.cpu_model_name') }}
where m.valid_to = timestamp '9999-12-31'
group by m.gpu_model_name, m.gpu_memory_gb
having machines_with_known_gpu = 0 or machines_with_known_cpu = 0
