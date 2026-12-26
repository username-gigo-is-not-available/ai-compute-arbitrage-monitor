{# One key for every spelling of a CPU: 'Intel(R) Xeon(R) Gold 6248 CPU @ 2.50GHz', 'Intel Xeon Gold 6248' and
   'Xeon Gold 6248' are all 'XEON 6248'. The family stays, since an EPYC and a Xeon can share a number. Null when the
   name has no family, e.g. 'Unknown CPU'. #}
{% macro cpu_key(cpu_model_name) %}
    {%- set name = "regexp_replace(split(regexp_replace(upper(" ~ cpu_model_name
        ~ "), r'\\((R|TM|C)\\)', ''), '@')[offset(0)], "
        ~ "r'\\d+(ST|ND|RD|TH) GEN|\\d+-CORES?.*|[\\d.]+ ?GHZ.*|OEM/TRAY.*|LGA.*|\\bWITH .*', '')" -%}
    {%- set filler = "r'PROCESSOR|\\b(AMD|INTEL|CPU|GOLD|SILVER|PLATINUM|BRONZE|EPYC|XEON|THREADRIPPER|RYZEN|CELERON|"
        ~ "PENTIUM|CORE|ULTRA|PRO|EXTREME|ATHLON|DUAL|I[3579])\\b'" -%}
    case
        when {{ name }} like '%EPYC%' then 'EPYC '
        when {{ name }} like '%XEON%' then 'XEON '
        when {{ name }} like '%THREADRIPPER%' then 'THREADRIPPER '
        when {{ name }} like '%RYZEN%' then 'RYZEN '
        when {{ name }} like '%CELERON%' then 'CELERON '
        when {{ name }} like '%PENTIUM%' then 'PENTIUM '
        when {{ name }} like '%ATHLON%' then 'ATHLON '
        when regexp_contains({{ name }}, r'\b(CORE|ULTRA)\b|\bI[3579][- ]') then 'CORE '
    end
    -- The 9 of 'Ryzen 9 9950X' goes too: some hosts leave it out.
    || nullif(
        regexp_replace(
            regexp_replace(regexp_replace({{ name }}, {{ filler }}, ' '), r'^\s*-?\s*[3579]\s+(\d)', r'\1'),
            r'[^A-Z0-9]', ''
        ),
        ''
    )
{% endmacro %}
