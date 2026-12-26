{{ config(severity = 'warn') }}

-- A CPU's TDP doesn't change: one more than 20% off the previous fetch is most likely a mistake in CodeCarbon's list.

with specs as (
    select
        *,
        lag(tdp_watts) over (partition by cpu_key order by snapshot_at) as previous_tdp_watts
    from {{ ref('int_cpu_specs') }}
)

select *
from specs
where
    snapshot_at = (select max(snapshot_at) from {{ ref('int_cpu_specs') }})
    and abs(tdp_watts - previous_tdp_watts) > 0.2 * previous_tdp_watts
