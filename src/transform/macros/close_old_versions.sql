-- Post-hook: ends every open row where the table's next version starts. "Next" is the table's next valid_from, not
-- the key's own, so a key that disappears (a block EVN drops, a delisted machine) ends too (#143, ADR-024).
{% macro close_old_versions() %}
    update {{ this }} as t
    set valid_to = versions.next_valid_from
    from (
        select
            valid_from,
            lead(valid_from) over (order by valid_from) as next_valid_from
        from {{ this }}
        group by valid_from
    ) as versions
    where
        t.valid_from = versions.valid_from
        and t.valid_to = '9999-12-31'
        and versions.next_valid_from is not null
{% endmacro %}
