{{ config(severity = 'warn') }}

-- A GPU variant without an official TDP, or whose machines all have a CPU missing from cpu_tdp, can't be costed and is
-- left out of fct_gpu_variants_by_tier (ADR-034). This warns with the ones in the latest census; add them to the seeds.

select
    m.gpu_model_name,
    m.gpu_memory_gb,
    count(*) as number_of_machines,
    any_value(g.tdp_watts) as gpu_tdp_watts,
    countif(c.tdp_watts is not null) as machines_with_known_cpu
from {{ ref('fct_machines') }} as m
left join {{ ref('gpu_tdp') }} as g
    on
        g.gpu_model_name = m.gpu_model_name
        and g.gpu_memory_gb = m.gpu_memory_gb
left join {{ ref('cpu_tdp') }} as c
    on c.cpu_model_name = m.cpu_model_name
where m.valid_to = timestamp '9999-12-31'
group by m.gpu_model_name, m.gpu_memory_gb
having gpu_tdp_watts is null or machines_with_known_cpu = 0
