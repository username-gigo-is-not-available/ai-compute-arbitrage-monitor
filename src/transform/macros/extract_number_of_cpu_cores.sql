{#- Clore.ai's "48/96" is cores/threads; Vast.ai counts threads. -#}
{% macro extract_number_of_cpu_cores(col) %}
    safe_cast(split({{ col }}, '/')[safe_offset(1)] as int64)
{% endmacro %}
