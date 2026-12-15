{{
    config(
        tags = ['exchange_rates'],
        materialized = 'table',
        partition_by = {
        'field': 'valid_from',
        'data_type': 'date'
    },
    cluster_by   = ['from_currency', 'to_currency'],
    post_hook    = "{{ close_old_versions(partition_by=['from_currency', 'to_currency']) }}"
    )
}}
with source as (
    select * from {{ ref('int_exchange_rates') }}
),

detected_changes as (
    select
        *,
        lag(value) over (
            partition by from_currency, to_currency
            order by timestamp
        ) as prev_value
    from source
),

changes_only as (
    select * from detected_changes
    where
        value != prev_value
        or prev_value is null
),

scd as (
    select
        {{ dbt_utils.generate_surrogate_key(['from_currency', 'to_currency', 'value', 'timestamp']) }} as skey,
        from_currency,
        to_currency,
        value,
        inverse_value,
        cast(timestamp as date) as valid_from,
        date '9999-12-31' as valid_to
    from changes_only
)

select * from scd
