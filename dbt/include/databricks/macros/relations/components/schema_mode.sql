{% macro schema_mode_clause() -%}
  {%- set schema_mode = config.get('schema_mode') -%}
  {%- if schema_mode -%}
    WITH SCHEMA {{ get_schema_mode(schema_mode) }}
  {%- endif -%}
{%- endmacro %}

{% macro get_schema_mode(schema_mode) -%}
  {%- set normalized = (schema_mode | string).split() | join(' ') | upper -%}
  {%- set valid_modes = ['BINDING', 'COMPENSATION', 'TYPE EVOLUTION', 'EVOLUTION'] -%}
  {%- if normalized not in valid_modes -%}
    {{ exceptions.raise_compiler_error("Invalid schema_mode '" ~ schema_mode ~ "'. Expected one of: binding, compensation, type evolution, evolution.") }}
  {%- endif -%}
  {{- normalized -}}
{%- endmacro %}

{% macro alter_schema_mode(target_relation, schema_mode) %}
  {{ log("Altering schema mode") }}
  {% call statement('main') %}
    {{- get_alter_schema_mode_sql(target_relation, schema_mode) }}
  {% endcall %}
{% endmacro %}

{% macro get_alter_schema_mode_sql(target_relation, schema_mode) -%}
  ALTER VIEW {{ target_relation.render() }} WITH SCHEMA {{ get_schema_mode(schema_mode) }}
{%- endmacro %}
