{# The part of the renter's price the host is paid, after the marketplace's fee (ADR-033). A marketplace without a
   share gets null, which the not_null test on host_share reports. #}
{% macro host_share(marketplace) %}
    case {{ marketplace }}
        when 'vast_ai' then {{ var('vast_ai_host_share') }}
        when 'clore_ai' then {{ var('clore_ai_host_share') }}
    end
{% endmacro %}
