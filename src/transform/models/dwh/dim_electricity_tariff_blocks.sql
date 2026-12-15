{{ config(
    tags         = ['electricity_tariff_blocks'],
    materialized = 'table',
    post_hook    = "{{ close_old_versions() }}"
) }}
with source as (
    select * from {{ ref('int_electricity_tariff_blocks') }}
),

scd as (
    select
        {{ dbt_utils.generate_surrogate_key(
            ['consumer_category', 'tariff_window_type', 'tariff_block_number', 'valid_from']
        ) }}
            as skey,
        consumer_category,
        tariff_window_type,
        tariff_block_number,
        lower_bound_kwh,
        upper_bound_kwh,
        valid_from,
        timestamp '9999-12-31' as valid_to
    from source
)

select * from scd
