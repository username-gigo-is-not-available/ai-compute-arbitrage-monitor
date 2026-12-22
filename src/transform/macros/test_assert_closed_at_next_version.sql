-- Rows that close_old_versions didn't end where the table's next version starts (9999-12-31 for the newest one). With a
-- source_column, the next version of the row's own source, as the macro closes them.
-- Used from schema.yml as assert_closed_at_next_version: dbt drops the test_ prefix.
{% macro test_assert_closed_at_next_version(model, source_column=none) %}

with versions as (
    select
        {% if source_column %}{{ source_column }},{% endif %}
        valid_from,
        lead(valid_from) over (
            {% if source_column %}partition by {{ source_column }}{% endif %}
            order by valid_from
        ) as next_valid_from
    from {{ model }}
    group by {% if source_column %}{{ source_column }}, {% endif %}valid_from
)

select t.*
from {{ model }} as t
inner join versions using ({% if source_column %}{{ source_column }}, {% endif %}valid_from)
where t.valid_to != coalesce(versions.next_valid_from, '9999-12-31')

{% endmacro %}
