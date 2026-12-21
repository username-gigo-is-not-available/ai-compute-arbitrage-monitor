-- Each census of the summary counts each machine of that census in fct_compute_offers once.

with summary as (
    select
        census_date,
        sum(number_of_machines) as machines
    from {{ ref('mart_gpu_market') }}
    group by census_date
),

fact as (
    select
        {{ evn_date('valid_from') }} as census_date,
        count(distinct machine_id) as machines
    from {{ ref('fct_compute_offers') }}
    group by census_date
)

select
    fact.census_date,
    summary.machines as summary_machines,
    fact.machines as fact_machines
from fact
left join summary on fact.census_date = summary.census_date
where summary.machines is null or summary.machines != fact.machines
