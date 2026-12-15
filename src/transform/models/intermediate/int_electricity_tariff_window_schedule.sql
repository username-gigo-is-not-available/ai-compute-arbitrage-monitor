{{
    config(
        tags = ['electricity_tariff_window_schedule']
    )
}}
with source as (
    select *
    from {{ ref('stg_electricity_tariff_window_schedule') }}
)

-- Silver already has one row per day and hour.
select
    day_of_week,
    start_hour as hour,
    tariff_window_type,
    {{ evn_day_start('valid_from') }} as valid_from,
    ingested_at,
    processed_at
from source
