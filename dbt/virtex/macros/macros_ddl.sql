{% macro create_new_table_as(database, schema_name, table_name, type, sql_query) %}

    {# Создание новой таблицы (возвращает relation). #}

    {% set create_table_sql %}
        create table if not exists {{ database }}.{{ schema_name }}.{{ table_name }} AS
        ( {{ sql_query }} )
    {% endset %}

    {{ run_query(create_table_sql) }}

    {% set relation_exists, relation = get_or_create_relation(database=database, schema=schema_name, identifier=table_name, type=type) %}

    {{ return(relation) }}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro drop_temp_relation(temp_relation) %}

    {# Удаление таблицы. #}

    {% do adapter.truncate_relation(temp_relation) %}
    {% do adapter.drop_relation(temp_relation) %}
    
{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro build_temp_sql_source(target_relation) %}  

    {# Создание временной таблицы #}

    {% set tmp_relation = make_temp_relation(target_relation) %}

    {% call statement('build_temp_sql_source_relation') %}
        {{ create_table_as(True, tmp_relation, sql) }}
    {% endcall %}

    {% do return(tmp_relation) %}
    
{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro build_snapshot_staging_table_dm(source_sql, target_relation, source_column_list, load_id, date_load, generate_hash_diff) %}

    {# Создание таблицы staging_table (Oracle). #}

    {% set tmp_relation = make_temp_relation(target_relation) %}

    {% set select_sql = snapshot_staging_table_dm_full_join(source_sql, target_relation, source_column_list, load_id, date_load, generate_hash_diff) %}

    {% call statement('build_snapshot_staging_relation') %}
        {{ create_table_as(True, tmp_relation, select_sql) }}
    {% endcall %}

    {% do return(tmp_relation) %}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------