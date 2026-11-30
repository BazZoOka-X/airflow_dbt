{% materialization scd2_dm, adapter='postgres' %}
    {%- set use_hash_diff = config.get('use_hash_diff') -%}
    {%- set target_schema_name = generate_schema_name(config.require('schema')) -%}
    {%- set target_table_name = config.require('alias') -%}
    {%- set meta_schema_name = config.require('meta_schema_name') -%}
    {%- set meta_table_name = config.require('meta_table_name') -%}
    {%- set sequence_name = config.require('sequence_name') -%}
    {%- set date_load = config.require('date_load') -%}
    {%- set primary_key_list = config.require('primary_key_list') -%}
    {%- set excluded_columns = config.require('excluded_columns') -%}

    {{ run_hooks(pre_hooks, inside_transaction=False) }} 
    {{ run_hooks(pre_hooks, inside_transaction=True) }}

    {# Получаем объект PostgresRelation таблицы-приёмника. Если таблицы-приёмника нет - создаём объект PostgresRelation. #}
    {%- set target_relation_exists, target_relation = get_or_create_relation(
        database=model.database, 
        schema=target_schema_name,
        identifier=target_table_name,
        type='table') -%}

    {# Если приёмник - не таблица, получаем исключение. #}
    {%- if not target_relation.is_table -%}
        {% do exceptions.relation_wrong_type(target_relation, 'table') %}
    {%- endif -%}

    {# Создаём таблицу temp_snapshot_source, возвращаем temp_source_relation. #}
    {%- set temp_source_relation = build_temp_sql_source(target_relation) -%}

    {# Выполняем проверку на наличие NULL в PK snapshot_source. Если есть NULL в PK - останавливаем программу. #}
    {{ number_of_nulls_val_in_pk(primary_key_list, temp_source_relation) }}

    {# Выполняем проверку на дубликаты в PK snapshot_source. Если есть дубли в PK - останавливаем программу #}
    {{ check_pk_duplicates(primary_key_list, temp_source_relation) }}

    {# Добавляем load_id, proceessed_dttm загрузки в таблицу с мета-данными. #}
    {%- set load_id = get_load_id(meta_schema_name, meta_table_name, sequence_name) -%}

    {# Получаем список атрибутов из temp_source_relation #}
    {%- set source_column_list = get_columns_in_query(sql) -%}

    {# Текстовка создания или обновления таблицы-приёмника. #}
    {%- if not target_relation_exists -%}

        {# Таблица-приёмник не существует - создаём SQL-скрипт для таблицы-приёмника. #}
        {% do log('СОЗДАЕМ ТАБЛИЦУ ПРИЕМНИК: ' ~target_relation, info=True) %}
        {% set build_sql = build_snapshot_table_dm(load_id, date_load, temp_source_relation, source_column_list, generate_hash_diff=use_hash_diff) %}
        {% set final_sql = create_table_as(False, target_relation, build_sql) %}

    {% else -%}
        {# Формируем скрипт таблицы snapshot_delta для обновления приёмника. #}
        {%- set staging_table = build_snapshot_staging_table_dm(temp_source_relation, target_relation, source_column_list, load_id, date_load, generate_hash_diff=use_hash_diff) -%}      

        {# Формируем SQL-скрипт для добавления и обновления строк в таблице-приёмнике. #}
        {%- set final_sql = snapshot_merge_sql_dm(
            target_relation = target_relation,
            source_relation = staging_table
            ) -%}

    {% endif %}

    {# Выполняем update + insert приёмника - final_sql. #}
    {% call statement('main') %}
        {{ final_sql }}
    {% endcall %}

    {# Отзываем роли. #}
    {% set should_revoke = should_revoke(target_relation_exists, full_refresh_mode=False) %}
    {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

    {% do persist_docs(target_relation, model) %}

    {{ run_hooks(post_hooks, inside_transaction=True) }}

    {{ adapter.commit() }}

    {# Удаляем таблицу snapshot_source. #}
    {% do drop_temp_relation(temp_source_relation) %}


    {# Обновление meta-таблицы. #}
    {% if staging_table is not defined %}

        {# Таблица snapshot_delta не найдена - делаем первую вставку в мета-таблицу. #}
        {% set first_insert_meta_sql = first_insert_meta(meta_schema_name, meta_table_name, target_relation, load_id) %}
        {% call statement('first_insert_meta') %}
            {{ first_insert_meta_sql }}
        {% endcall %}

    {% else %}

        {# Таблица snapshot_delta найдена - обновляем мета-таблицу. #}
        {% do delete_row_reload_day_on_day(target_relation) %}
        {% set insert_meta_sql = insert_meta_dm(meta_schema_name, meta_table_name, target_relation, staging_table, primary_key_list, load_id) %}
        {% call statement('insert_meta') %}
            {{ insert_meta_sql }}
        {% endcall %}
        
    {% endif %}

    {{ adapter.commit() }}

    {{ run_hooks(post_hooks, inside_transaction=False) }}

    {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}