{#- "PNY CS3040 1TB SSD 809.496GB" gives 809.496. -#}
{% macro extract_disk_space_gb(col) %}
    safe_cast(regexp_extract({{ col }}, r'([0-9.]+)GB$') as float64)
{% endmacro %}
