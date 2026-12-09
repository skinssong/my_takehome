{% macro element_columns() %}
  {#- Compile-time discovery: the mart pivots whatever elements the target
      stations' inventory reports. Adding or removing an element in the config
      unit map, or a station whose inventory lists a different element set,
      changes the mart's columns without editing SQL. -#}
  {% if not execute %}
    {{ return([]) }}
  {% endif %}
  {% set query %}
    select element, max(column_name) as column_name, min(ordinal) as ordinal
    from {{ ref('int_element_catalog') }}
    group by element
    order by ordinal
  {% endset %}
  {% set result = run_query(query) %}
  {% set columns = [] %}
  {% for row in result.rows %}
    {% do columns.append({'element': row[0], 'column_name': row[1]}) %}
  {% endfor %}
  {{ return(columns) }}
{% endmacro %}
