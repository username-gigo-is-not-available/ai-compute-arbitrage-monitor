{#- "PNY CS3040 1TB SSD 809.496GB" gives "PNY CS3040 1TB SSD". -#}
{% macro extract_disk_model_name(col) %}
    regexp_extract({{ col }}, r'^(.*) [0-9.]+GB$')
{% endmacro %}
