-- Rows that don't end where the table's next version starts (or at 9999-12-31 for the newest one), i.e. what the
-- close_old_versions post-hook must leave behind.
-- Used from schema.yml as assert_closed_at_next_version: dbt drops the test_ prefix.
{% macro test_assert_closed_at_next_version(model, partition_by=[]) %}

{% set partition = 'partition by ' ~ partition_by | join(', ') if partition_by else '' %}
{% set version = (partition_by + ['valid_from']) | join(', ') %}

with versions as (
    select
        *,
        lead(valid_from) over ({{ partition }} order by valid_from) as next_valid_from
    from (select distinct {{ version }} from {{ model }})
)

select t.*
from {{ model }} as t
inner join versions as v using ({{ version }})
where t.valid_to != coalesce(v.next_valid_from, '9999-12-31')

{% endmacro %}
