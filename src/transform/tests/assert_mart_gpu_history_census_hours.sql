-- mart_gpu_history prices each census at every local hour of its census date, with every costed machine (#40).
--   1. Each census has one row set per local hour of its date: 24 hours, or 23/25 on a DST change day.
--   2. Each (marketplace, census, hour, tier) counts every machine of the census exactly once, except those of
--      a variant without a cost (ADR-034).
--   3. Each hour's window is the EVN schedule's window at that local hour, recomputed with datetime() independently
--      of the evn_* macros (ADR-021).

-- Worked out from the specs, not read from fct_gpu_variants_by_tier, so a variant wrongly missing there fails too.
with costed_variants as (
    select distinct
        m.valid_from,
        m.gpu_model_name,
        m.gpu_memory_gb
    from {{ ref('fct_machines') }} as m
    inner join {{ ref('dim_gpu_specs') }} as g
        on g.gpu_model_name = m.gpu_model_name
    inner join {{ ref('dim_cpu_specs') }} as c
        on c.cpu_key = {{ cpu_key('m.cpu_model_name') }}
),

census_machines as (
    select
        m.marketplace,
        m.valid_from as census_at,
        count(distinct if(v.gpu_model_name is not null, m.machine_id, null)) as expected_count
    from {{ ref('fct_machines') }} as m
    left join costed_variants as v
        on
            v.valid_from = m.valid_from
            and v.gpu_model_name = m.gpu_model_name
            and v.gpu_memory_gb = m.gpu_memory_gb
    group by m.marketplace, m.valid_from
),

-- Starts from the fact's censuses, so a census missing from the mart fails with 0 hours.
hour_counts as (
    select
        c.marketplace,
        c.census_at,
        cast(null as timestamp) as history_hour,
        'hour count' as failure,
        count(distinct h.history_hour) as actual_count,
        any_value(timestamp_diff(
            timestamp(date_add({{ evn_date('c.census_at') }}, interval 1 day), '{{ var("evn_timezone") }}'),
            timestamp({{ evn_date('c.census_at') }}, '{{ var("evn_timezone") }}'),
            hour
        )) as expected_count
    from census_machines as c
    left join {{ ref('mart_gpu_history') }} as h
        on h.census_at = c.census_at and h.marketplace = c.marketplace
    group by c.marketplace, c.census_at
),

machine_counts as (
    select
        h.marketplace,
        h.census_at,
        h.history_hour,
        'machine count' as failure,
        sum(h.number_of_machines) as actual_count,
        any_value(c.expected_count) as expected_count
    from {{ ref('mart_gpu_history') }} as h
    inner join census_machines as c
        on c.census_at = h.census_at and c.marketplace = h.marketplace
    group by h.marketplace, h.census_at, h.history_hour, h.tariff_tier_skey
),

local_hours as (
    select distinct
        marketplace,
        census_at,
        history_hour,
        scheduled_tariff_window_type,
        datetime(history_hour, '{{ var("evn_timezone") }}') as local_history_datetime
    from {{ ref('mart_gpu_history') }}
),

window_mismatches as (
    select
        l.marketplace,
        l.census_at,
        l.history_hour,
        'scheduled window' as failure,
        null as actual_count,
        null as expected_count
    from local_hours as l
    left join {{ ref('dim_electricity_tariff_window_schedule') }} as s
        on
            s.day_of_week = mod(extract(dayofweek from l.local_history_datetime) + 5, 7) + 1
            and s.hour = extract(hour from l.local_history_datetime)
            and l.history_hour >= s.valid_from
            and l.history_hour < s.valid_to
    where
        s.tariff_window_type is null
        or s.tariff_window_type != l.scheduled_tariff_window_type
)

select * from hour_counts
where actual_count != expected_count
union all
select * from machine_counts
where actual_count != expected_count
union all
select * from window_mismatches
