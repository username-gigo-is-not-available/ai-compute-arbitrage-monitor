{#- Hosts report a little less than the card's size (23.99 GB for a 24 GB card), so snap to the marketed size; halfway
   between two, the larger. -#}
{% macro round_gpu_gb(col) %}
(
    select t
    from unnest([
        2, 3, 4, 5, 6, 8, 10, 11, 12, 16, 20, 24, 32, 40, 48, 64, 72, 80, 84, 96, 140, 180
    ]) as t
    order by abs(t - {{ col }}), t desc
    limit 1
)
{% endmacro %}
