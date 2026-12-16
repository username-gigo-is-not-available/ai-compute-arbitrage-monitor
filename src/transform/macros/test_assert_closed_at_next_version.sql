-- Rows that close_old_versions didn't end where the table's next version starts (9999-12-31 for the newest one).
-- Used from schema.yml as assert_closed_at_next_version: dbt drops the test_ prefix.
{% macro test_assert_closed_at_next_version(model) %}

with versions as (
    select
        valid_from,
        lead(valid_from) over (order by valid_from) as next_valid_from
    from {{ model }}
    group by valid_from
)

select t.*
from {{ model }} as t
inner join versions using (valid_from)
where t.valid_to != coalesce(versions.next_valid_from, '9999-12-31')

{% endmacro %}
