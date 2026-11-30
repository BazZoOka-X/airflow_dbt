{% macro if_exists (table_name) %}

{%- set source_relation = adapter.get_relation(
      database=model.database,
      schema="DWH_V_DDS",
      identifier = table_name) -%}

{% set table_exists=source_relation is not none %}

{{ return(table_exists) }}

{%- endmacro %}
