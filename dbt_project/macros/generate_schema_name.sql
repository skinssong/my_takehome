{% macro generate_schema_name(custom_schema_name, node) -%}
    {#- Use the configured schema verbatim instead of prefixing it with the
        target schema, so models land in staging / intermediate / marts. -#}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
