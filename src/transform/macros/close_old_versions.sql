{#- Post-hook: ends every open row where the table's next version starts. "Next" is the table's next valid_from, not
    the key's own next row, so a key that disappears (a block EVN drops, a delisted machine) ends too (#143,
    ADR-024). partition_by is for a table whose keys change separately, like one currency pair of several. -#}
{% macro close_old_versions(partition_by=[]) %}
    {% set partition = 'partition by ' ~ partition_by | join(', ') if partition_by else '' %}
    {% set version = (partition_by + ['valid_from']) | join(', ') %}
    update {{ this }} as t
    set valid_to = v.next_valid_from
    from (
        select
            *,
            lead(valid_from) over ({{ partition }} order by valid_from) as next_valid_from
        from (select distinct {{ version }} from {{ this }})
    ) as v
    where
        t.valid_to = '9999-12-31'
        and v.next_valid_from is not null
    {%- for col in partition_by + ['valid_from'] %}
        and t.{{ col }} = v.{{ col }}
    {%- endfor %}
{% endmacro %}
