-- Post-hook: ends every open row where the table's next version starts. "Next" is the table's next valid_from, not
-- the key's own, so a key that disappears (a block EVN drops, a delisted machine) ends too (#143, ADR-024). A table
-- with several sources passes the column that names them: each source's rows end at its own next version.
{% macro close_old_versions(source_column=none) %}
    update {{ this }} as t
    set valid_to = versions.next_valid_from
    from (
        select
            {% if source_column %}{{ source_column }},{% endif %}
            valid_from,
            lead(valid_from) over (
                {% if source_column %}partition by {{ source_column }}{% endif %}
                order by valid_from
            ) as next_valid_from
        from {{ this }}
        group by {% if source_column %}{{ source_column }}, {% endif %}valid_from
    ) as versions
    where
        t.valid_from = versions.valid_from
        {% if source_column %}and t.{{ source_column }} = versions.{{ source_column }}{% endif %}
        and t.valid_to = '9999-12-31'
        and versions.next_valid_from is not null
{% endmacro %}
