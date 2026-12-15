{{ config(
    tags         = ['electricity_tariff_window_schedule'],
    materialized = 'table',
    post_hook    = "{{ close_old_versions() }}"
) }}
with source as (
    select * from {{ ref('int_electricity_tariff_window_schedule') }}
),

scd as (
    select
        {{ dbt_utils.generate_surrogate_key(['day_of_week', 'hour', 'valid_from']) }} as skey,
        day_of_week,
        hour,
        tariff_window_type,
        valid_from,
        timestamp '9999-12-31' as valid_to
    from source
)

select * from scd
