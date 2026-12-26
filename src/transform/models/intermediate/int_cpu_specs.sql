{{
    config(
        tags = ['cpu_specs']
    )
}}
-- One row per CPU: its TDP from the list CodeCarbon itself uses, its cores from Intel's and AMD's lists. The highest
-- TDP, because two CPUs can share a key and hosts have the newer one (a Xeon 5120 of 2006 and a Xeon Gold 5120).
with source as (
    select
        *,
        {{ cpu_key('cpu_model_name') }} as cpu_key
    from {{ ref('stg_cpu_specs') }}
)

select
    cpu_key,
    max(if(list_name = 'cpu_power', tdp_watts, null)) as tdp_watts,
    min(number_of_cores) as number_of_cores,
    snapshot_at
from source
where cpu_key is not null
group by cpu_key, snapshot_at
having tdp_watts is not null
