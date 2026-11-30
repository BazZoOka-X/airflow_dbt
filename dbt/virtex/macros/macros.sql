{% macro target_columns(target_relation, exclude_columns_list, return_column_list=false, prefix_col='') %}

    {# Определение списка полей таблицы. #}

    {{ return(adapter.dispatch('target_columns')(target_relation, exclude_columns_list, return_column_list, prefix_col)) }}

{%- endmacro %}


{% macro postgres__target_columns(target_relation, exclude_columns_list, return_column_list=false, prefix_col='') %}
    {%- set lower_exclude_columns_list = exclude_columns_list | lower -%}
    {%- set columns_list = adapter.get_columns_in_relation(target_relation) | reject('in', lower_exclude_columns_list) | list -%}
    {% if return_column_list %}
        {{ return(columns_list) }}
    {% else %}
        {%- set prefixed_columns = [] -%}
        {%- for col in columns_list -%}
            {%- do prefixed_columns.append(prefix_col ~ col) -%}
        {%- endfor -%}
        {{ return(prefixed_columns | join(',\n')) | indent(4) }}
    {% endif %}
{% endmacro -%}
------------------------------------------------------------------------------------------------------------------------

{% macro get_need_columns_list(columns_list, exclude_columns_list=none, return_column_list=none, prefix_col='') %}

    {% if exclude_columns_list is not none %}
        {%- set lower_exclude_columns_list = exclude_columns_list | lower %}
        {%- set columns_list = columns_list | reject('in', lower_exclude_columns_list) | list %}
    {% endif %}

    {% set result_columns_list = [] %}
    {% for column in columns_list %}
        {% do result_columns_list.append(prefix_col ~ column) %}
    {% endfor %}
    {% if return_column_list is not none %}
        {{ return(result_columns_list) }}
    {% else %}
        {%- set output = result_columns_list | join(',\n') | indent(12) %}
        {{ return(output) }}
    {% endif %}    

{% endmacro -%}
------------------------------------------------------------------------------------------------------------------------

{% macro get_source_columns_list(source_columns, excluded_columns) %}

    {# Исключение технических полей из списка полей источника. #}

    {% set source_columns_list = [] %}

    {% for column in source_columns %}
        {% if column not in excluded_columns %}
            {% do source_columns_list.append(column) %}
        {% endif %}
    {% endfor %}

    {{ return(source_columns_list) }}

{% endmacro -%}
------------------------------------------------------------------------------------------------------------------------


{% macro get_or_create_relation(database, schema, identifier, type) %}

    {# Определение или создание объекта PostgresRelaton. #}

    {%- set target_relation = adapter.get_relation(database=database, schema=schema, identifier=identifier) %}
    
    {% if target_relation %}
        {% do return([true, target_relation]) %}
    {% endif %}
    
    {%- set new_relation = api.Relation.create(
        database=database,
        schema=schema,
        identifier=identifier,
        type=type
    ) -%}
    {% do return([false, new_relation]) %}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro get_model_database(model_database) %}    
    
    {# Определяем имя базы данных. #}

    {% if model_database == 'None' or model_database is undefined or model_database is none %}
        {% set model_database = get_database_name() %}
    {% endif %}
    {% do return(model_database) %}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro count_all_rows(target_relation) %}
    SELECT COUNT(*) FROM {{ target_relation }}
{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro count_rows_flg(max_date, type_flg, source_relation=sql) %}

    {# Возвращает кол-во строк из таблицы-источника с определенным флагом и за дату max_date #}

    SELECT COUNT(*)
    FROM ( {{ source_relation }} )
    WHERE DLT_STAT = '{{ type_flg }}' AND SNAPSHOT_DATE = TO_TIMESTAMP('{{ max_date }}', 'YYYY-MM-DD HH24:MI:SS.FF')

{%- endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro number_of_nulls_val_in_pk(primary_key_list, target_source=sql) %}

    {# Остановка программы, в случае наличия NULL в списке PK. #}

    {% if primary_key_list | length == 0 %}
        {{ exceptions.raise_compiler_error("Primary key list is empty.") }}
    {% endif %}

    {% set number_of_nulls_val_in_pk %}
        SELECT count(*)
        FROM 
            {{ target_source }}
        WHERE
        {% for attribute in primary_key_list -%}
            {{ attribute }} IS NULL {% if not loop.last -%} OR {% endif -%}
        {% endfor -%}
    {% endset %}

    {% set result_number_of_nulls_val_in_pk = run_query(number_of_nulls_val_in_pk) %}

    {% set number_of_nulls_in_pk = result_number_of_nulls_val_in_pk.columns[0].values()[0] %}
    
    {% if number_of_nulls_in_pk != 0 %}
        {{ exceptions.raise_compiler_error(number_of_nulls_in_pk ~ " NULL values were found in the attributes of the primary key") }}
    {% endif %}

{% endmacro %}


{% macro check_pk_duplicates(primary_key_list, target_source) %}

   {# Остановка программы, в случае дублей в списке PK. #}

    {% if primary_key_list | length == 0 %}
        {{ exceptions.raise_compiler_error("Primary key list is empty.") }}
    {% endif %}

    {% set number_of_dups_in_pk_query %}
        SELECT COALESCE(SUM(count - 1), 0) as duplicate_count
        FROM (
            SELECT COUNT(*) as count
            FROM 
                {{ target_source }}
            GROUP BY
            {% for pk in primary_key_list -%}
                {{ pk }}{% if not loop.last -%}, {% endif -%}
            {% endfor %}
            HAVING COUNT(*) > 1
        ) duplicates 
    {% endset %}

    {% set result_number_of_dups_in_pk = run_query(number_of_dups_in_pk_query) %}

    {% set number_of_dups_in_pk = result_number_of_dups_in_pk.columns[0].values()[0] %}
    
    {% if number_of_dups_in_pk != 0 %}
        {{ exceptions.raise_compiler_error(number_of_dups_in_pk ~ " duplicate values were found in the attributes of the primary key") }}
    {% endif %}

  
{% endmacro %}

{% macro build_sql_tech_attr(load_id, sql) %}

    select sbq.*,
        CAST({{ load_id }} AS INTEGER) as load_id
    from (
        {{ sql }}
    ) sbq

{% endmacro %}

