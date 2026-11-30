{% macro get_rate_fields() %}

{%- set columns = adapter.get_columns_in_relation( source('DWH_V_DDS', 'FX_RATE_HIST_EAIS') ) -%}

{%- set rates_list = [] -%}

{% for column in columns -%}
    {% if column['column'] != 'CURRENCY_NSID' and column['column'] != 'FX_RATE_DT' and column['column'] != 'LOAD_ID' and column['column'] != 'EFFECTIVE_FROM_DTTM' and column['column'] != 'EFFECTIVE_TO_DTTM' and column['column'] != 'DELETED_FLG' -%}
        {{ rates_list.append(column['column']) }}
    {% endif -%}
{% endfor -%} 
  
  {{ return(rates_list) }}
  
{% endmacro %}