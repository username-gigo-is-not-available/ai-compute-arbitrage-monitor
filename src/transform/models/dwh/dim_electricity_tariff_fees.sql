{{ config(
    tags         = ['electricity_tariff_fees'],
    materialized = 'table',
    post_hook    = "{{ close_old_versions() }}"
) }}
with source as (
    select * from {{ ref('int_electricity_tariff_fees') }}
),

scd as (
    select
        {{ dbt_utils.generate_surrogate_key(['consumer_category', 'fee_type', 'valid_from']) }} as skey,
        consumer_category,
        fee_type,
        label,
        metric,
        value,
        valid_from,
        timestamp '9999-12-31' as valid_to
    from source
)

select * from scd
