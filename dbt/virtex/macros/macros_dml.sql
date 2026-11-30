{% macro reload_table_dm(target_relation, date_reload, primary_key_list) %}

    {# Обновление 'EFFECTIVE_TO_DTTM = 5999-12-31 23:59:59' таблицы-приёмника в слое dm. #}

    {{ return(adapter.dispatch('reload_table_dm')(target_relation, date_reload, primary_key_list)) }}

{%- endmacro %}


{% macro oracle__reload_table_dm (target_relation, date_reload, primary_key_list) %}

    {% set query_reload_table %}
        MERGE INTO {{ target_relation }} t
            USING (
                    SELECT *
                    FROM {{ target_relation }}
                    WHERE TRUNC(EFFECTIVE_FROM_DTTM, 'DDD') = TO_DATE({{ date_reload }}, 'YYYY-MM-DD')
                    AND EFFECTIVE_TO_DTTM != TO_TIMESTAMP('5999-12-31 23:59:59','yyyy/mm/dd hh24:mi:ss')
                    ) s
        ON (
            {% for key in primary_key_list -%}
                t.{{ key }} = s.{{ key }} {% if not loop.last %}AND{% endif %}
            {% endfor -%}
            )
        WHEN MATCHED THEN UPDATE SET
            t.EFFECTIVE_TO_DTTM = TO_TIMESTAMP('5999-12-31 23:59:59','yyyy/mm/dd hh24:mi:ss')
                WHERE t.EFFECTIVE_TO_DTTM = s.EFFECTIVE_TO_DTTM
    {% endset %}
    {% do run_query(query_reload_table) %}
    
{%- endmacro %}


{% macro postgres__reload_table_dm (target_relation, date_reload, primary_key_list) %}

    {% set query_reload_table %}
        UPDATE {{ target_relation }} t
           SET EFFECTIVE_TO_DTTM = TO_TIMESTAMP('5999-12-31 23:59:59', 'yyyy/mm/dd hh24:mi:ss')
        FROM (
                SELECT *
                FROM {{ target_relation }}
                WHERE DATE_TRUNC('day', EFFECTIVE_FROM_DTTM)::DATE = TO_DATE({{ date_reload }}, 'YYYY-MM-DD')
                AND EFFECTIVE_TO_DTTM != TO_TIMESTAMP('5999-12-31 23:59:59','yyyy/mm/dd hh24:mi:ss')
             ) s
        WHERE   {% for key in primary_key_list -%}
                    t.{{ key }} = s.{{ key }} 
                    {% if not loop.last %}AND{% endif %}
                {% endfor -%}
          AND t.EFFECTIVE_TO_DTTM = s.EFFECTIVE_TO_DTTM  
    {% endset %}
    {% do run_query(query_reload_table) %}
    
{%- endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro reload_table(target_relation, exclude_columns_list, date_reload, primary_key_list) %}

    {# Для dm используется macro reload_table_dm. #}
    {# Обновление 'EFFECTIVE_TO_DTTM = 5999-01-01' таблицы-приёмника. #}

    {{ return(adapter.dispatch('reload_table')(target_relation, exclude_columns_list, date_reload, primary_key_list)) }}

{%- endmacro %}


{% macro oracle__reload_table (target_relation, exclude_columns_list, date_reload, primary_key_list) %}

    {# Если за сегодня уже загружали данные в скд-2 таблицу, приводит эту таблицу к виду, как будто сегодня их еще не загружали. #}

    {% set query_reload_table %}
        MERGE INTO {{ target_relation }} t
            USING (
                    SELECT 
                        {{ target_columns(target_relation, exclude_columns_list=exclude_columns_list) }},
                        EFFECTIVE_FROM_DTTM - INTERVAL '1' SECOND AS EFFECTIVE_TO_DTTM
                    FROM {{ target_relation }}
                    WHERE TRUNC(EFFECTIVE_FROM_DTTM, 'DDD') = TO_DATE('{{ date_reload }}', 'YYYY-MM-DD')
                    ) s
        ON (
            {% for key in primary_key_list -%}
                t.{{ key }} = s.{{ key }}
                {% if not loop.last %}AND{% endif %}
            {% endfor -%}
            )
        WHEN MATCHED THEN UPDATE SET
            t.EFFECTIVE_TO_DTTM = TO_DATE('5999-12-31 23:59:59', 'YYYY-MM-DD')
                WHERE t.EFFECTIVE_TO_DTTM = s.EFFECTIVE_TO_DTTM
    {% endset %}
    {% do run_query(query_reload_table) %}
{%- endmacro %}


{% macro postgres__reload_table(target_relation, exclude_columns_list, date_reload, primary_key_list) %}

    {% set query_reload_table %}
        UPDATE {{ target_relation }} t
           SET EFFECTIVE_TO_DTTM = TO_TIMESTAMP('5999-12-31 23:59:59', 'yyyy/mm/dd hh24:mi:ss')
        FROM (
                SELECT {{ target_columns(target_relation, exclude_columns_list=exclude_columns_list) }},
                       EFFECTIVE_FROM_DTTM - INTERVAL '1' SECOND AS EFFECTIVE_TO_DTTM
                FROM {{ target_relation }}
                WHERE DATE_TRUNC('day', EFFECTIVE_FROM_DTTM)::DATE = TO_DATE({{ date_reload }}, 'YYYY-MM-DD')
              ) s
        WHERE   {% for key in primary_key_list -%}
                    t.{{ key }} = s.{{ key }}
                    {% if not loop.last %}AND{% endif %}
                {% endfor -%}
         AND t.EFFECTIVE_TO_DTTM = s.EFFECTIVE_TO_DTTM
    {% endset %}
    {% do run_query(query_reload_table) %}

{%- endmacro %}
------------------------------------------------------------------------------------------------------------------------



{% macro delete_row_date(target_relation, date_stamp) %}

    {# Удаление строк из таблицы-приёмника, в которых EFFECTIVE_FROM_DTTM > date_stamp. #}

    {{ return(adapter.dispatch('delete_row_date')(target_relation, date_stamp)) }}

{%- endmacro %}


{% macro oracle__delete_row_date(target_relation, date_stamp) %}

    {% set query_delete_rows %}
        DELETE FROM {{ target_relation }}
        WHERE TRUNC(EFFECTIVE_FROM_DTTM, 'DDD') > TO_DATE({{ date_stamp }}, 'YYYY-MM-DD')
    {% endset %}
    {% do run_query(query_delete_rows) %}

{% endmacro %}


{% macro postgres__delete_row_date(target_relation, date_stamp) %}

    {% set query_delete_rows %}
        DELETE FROM {{ target_relation }}
        WHERE DATE_TRUNC('day', EFFECTIVE_FROM_DTTM)::DATE > TO_DATE({{ date_stamp }}, 'YYYY-MM-DD')
    {% endset %}
    {% do run_query(query_delete_rows) %}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro delete_row_reload_day_on_day(target_relation) %}

    {# Удаление строк в которых EFFECTIVE_FROM_DTTM > EFFECTIVE_TO_DTTM в таблице-приёмнике. #}

    {% set query_delete_rows_day_on_day %}
        DELETE FROM {{ target_relation }}
        WHERE EFFECTIVE_FROM_DTTM > EFFECTIVE_TO_DTTM
    {% endset %}
    {% do run_query(query_delete_rows_day_on_day) %}


{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro get_load_id(meta_schema_name, meta_table_name, sequence_name) %}

    {# Добавление LOAD_ID, PROCEESSED_DTTM загрузки в таблицу с мета-данными. #}

    {{ return(adapter.dispatch('get_load_id')(meta_schema_name, meta_table_name, sequence_name)) }}

{%- endmacro %}


{% macro oracle__get_load_id(meta_schema_name, meta_table_name, sequence_name) %}

    {% set query_get_load_id %}
        select {{meta_schema_name}}.{{sequence_name}}.nextval from dual
    {% endset %}

    {% set results_load_id = run_query(query_get_load_id) %}

    {% if execute %}
        {% set new_load_id = results_load_id.columns[0].values()[0] %}
    {% else %}
        {% set new_load_id = [] %}
    {% endif %}

    {% set query_get_time %}
        SELECT TO_CHAR(CURRENT_TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS.FF') FROM DUAL
    {% endset %}
    {% set results_times = run_query(query_get_time) %}
        {% if execute %}
            {% set time_load = results_times.columns[0].values()[0] %}
        {% else %}
            {% set time_load = [] %}
        {% endif %}    

    {% set query_insert_time %}
        INSERT INTO {{meta_schema_name}}.{{meta_table_name}} (LOAD_ID, PROCEESSED_DTTM)
            SELECT {{new_load_id}} ,TO_TIMESTAMP('{{ time_load }}', 'YYYY-MM-DD HH24:MI:SS.FF') FROM DUAL
    {% endset %}
    {% do run_query(query_insert_time) %}

    {{ return(new_load_id) }}

{%- endmacro %}


{% macro postgres__get_load_id(meta_schema_name, meta_table_name, sequence_name) %}

    {% set query_get_load_id %}
        SELECT nextval('{{meta_schema_name}}.{{sequence_name}}')
    {% endset %}

    {% set results_load_id = run_query(query_get_load_id) %}

    {% if execute %}
        {% set new_load_id = results_load_id.columns[0].values()[0] %}
    {% else %}
        {% set new_load_id = [] %}
    {% endif %}

    {% set query_get_time %}
        SELECT TO_CHAR(NOW(), 'YYYY-MM-DD HH24:MI:SS.FF3')
    {% endset %}
    {% set results_times = run_query(query_get_time) %}
        {% if execute %}
            {% set time_load = results_times.columns[0].values()[0] %}
        {% else %}
            {% set time_load = [] %}
        {% endif %}    

    {% set query_insert_time %}
        INSERT INTO {{meta_schema_name}}.{{meta_table_name}} (LOAD_ID, PROCEESSED_DTTM)
            SELECT {{ new_load_id }}, TO_TIMESTAMP('{{ time_load }}', 'YYYY-MM-DD HH24:MI:SS.FF3')
    {% endset %}
    {% do run_query(query_insert_time) %}

    {{ return(new_load_id) }}

{%- endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro get_max_date(target_relation) %}

    {# Получение MAX(EFFECTIVE_FROM_DTTM) из таблицы-приёмника. #}

    {{ return(adapter.dispatch('get_max_date')(target_relation)) }}

{%- endmacro %}


{% macro oracle__get_max_date(target_relation) %}

    {# Возвращает последнюю дату загрузки в скд-2 #} 

    {% set get_max_date %}
        SELECT MAX(EFFECTIVE_FROM_DTTM)
        FROM {{ target_relation }}
    {% endset %}
    {% set results_max_dates = run_query(get_max_date) %}
    {% set max_date = results_max_dates.columns[0].values()[0] %}
    {{ return(max_date) }}

{% endmacro%}


{% macro postgres__get_max_date(target_relation) %}

    {% set get_max_date %}
        SELECT MAX(EFFECTIVE_FROM_DTTM)::timestamp
        FROM {{ target_relation }}
    {% endset %}
    {% set results_max_dates = run_query(get_max_date) %}
    {% set max_date = results_max_dates.columns[0].values()[0] %}
    
    {{ return(max_date) }}

{% endmacro%}
------------------------------------------------------------------------------------------------------------------------


{% macro first_insert_meta(meta_schema_name, meta_table_name, target_relation, load_id) %}

    {# Первая вставка в таблицу с мета-данными. #}

    UPDATE {{ meta_schema_name }}.{{ meta_table_name }}
        SET 
            DAG_ID = '{{ var('dag_id') }}',
            TASK_ID = '{{ var('task_id') }}',
            DAG_EXECUTION_DTTM = TO_TIMESTAMP('{{ var('date_load') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
            AF_RUN_QUEUED_AT = TO_TIMESTAMP('{{ var('af_run_queued_at') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
            SOURCE_NAME = '{{ var('source_name') }}',
            SUCCESS = 1,
            TABLE_NAME = '{{ target_relation.table }}',
            INSERT_ROWS = (SELECT COUNT(*) FROM {{ target_relation }}),
            UPDATE_ROWS = 0,
            DELETE_ROWS = 0,
            SCHEMA_NAME = '{{ target_relation.schema }}'            
        WHERE LOAD_ID = {{ load_id }}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro insert_meta_dm(meta_schema_name, meta_table_name, target_relation, temp_relation_table, primary_key_list, load_id) %}

    {# Обновление данных об измененных строках в таблице с метаданными в слое dm. #}

    UPDATE {{ meta_schema_name }}.{{ meta_table_name }}
        SET 
            DAG_ID = '{{ var('dag_id') }}',
            TASK_ID = '{{ var('task_id') }}',
            DAG_EXECUTION_DTTM = TO_TIMESTAMP('{{ var('date_load') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
            AF_RUN_QUEUED_AT = TO_TIMESTAMP('{{ var('af_run_queued_at') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
            SOURCE_NAME = '{{ var('source_name') }}',
            SUCCESS = 1,
            TABLE_NAME = '{{ target_relation.table }}',
            INSERT_ROWS = (
                            WITH cte as (
                                            SELECT {% for pk in primary_key_list -%}
                                                        {{ pk }}{% if not loop.last %}, {% endif -%}
                                                   {% endfor %}
                                            FROM {{ temp_relation_table }}
                                            GROUP BY {% for pk in primary_key_list -%}
                                                        {{ pk }}{% if not loop.last %}, {% endif -%}
                                                     {% endfor %}
                                            HAVING COUNT(*) = 1
                                        )
                            SELECT COUNT(*)
                            FROM cte
                           ),
            UPDATE_ROWS = (SELECT COUNT(*) FROM {{ temp_relation_table }} WHERE dlt_stat ='U'),
            DELETE_ROWS = (SELECT COUNT(*) FROM {{ temp_relation_table }} WHERE dlt_stat ='D'),
            SCHEMA_NAME = '{{ target_relation.schema }}'
        WHERE LOAD_ID = {{ load_id }}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------
{% macro snapshot_hash_arguments(columns) %}
    md5(
        {% for col in columns -%}
            coalesce(cast({{ col }} as varchar), '')
            {%- if not loop.last %} || '|' || {% endif -%}
        {% endfor -%}
    )
{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro build_snapshot_table_dm(load_id, date_load, target_source, source_column_list, generate_hash_diff=none) %}

    {{ return(adapter.dispatch('build_snapshot_table_dm')(load_id, date_load, target_source, source_column_list, gener_hateash_diff)) }}

{%- endmacro %}


{% macro postgres__build_snapshot_table_dm(load_id, date_load, target_source, source_column_list, generate_hash_diff=none) %}

    {%- set pk_list = config.require('primary_key_list') -%}
    {%- set concat_pk = pk_list | join("|| '-' ||") -%}
    {%- set exclude_columns_list = var('excluded_columns') + pk_list -%}
    {%- set all_columns = get_need_columns_list(source_column_list, var('excluded_columns')) -%}
    {%- set hash_columns = get_need_columns_list(source_column_list, exclude_columns_list, return_column_list=true) -%}

    select 
        {{ all_columns }},
        {% if generate_hash_diff is not none -%}
            {{ snapshot_hash_arguments(hash_columns) }} as hash_diff,
        {% endif -%}
        md5(
            coalesce(cast({{ concat_pk }} as varchar ), '') || '|' || 
            coalesce(cast(now()::timestamp without time zone as varchar ), '')
            ) as hash_pk,
        {{ load_id }}::INTEGER as load_id,
        TO_TIMESTAMP({{ date_load }}, 'yyyy/mm/dd hh24:mi:ss') as effective_from_dttm,
        TO_TIMESTAMP('5999-12-31 23:59:59', 'yyyy/mm/dd hh24:mi:ss') as effective_to_dttm,
        0 as deleted_flg
    from {{ target_source }}
{% endmacro %}
------------------------------------------------------------------------------------------------------------------------

{% macro snapshot_staging_table_dm_full_join(source_relation, target_relation, source_column_list, load_id, date_load, generate_hash_diff=none) -%}

    {%- set pk_list = config.require('primary_key_list') -%}
    {%- set concat_pk = pk_list | join("|| '-' ||") -%}

    {%- set all_columns = get_need_columns_list(source_column_list, var('excluded_columns')) -%}
    {%- set all_columns_list = get_need_columns_list(source_column_list, var('excluded_columns'), return_column_list=true) -%}

    {%- set exclude_columns_list = var('excluded_columns') + pk_list -%}
    {%- set non_pk_columns_list = get_need_columns_list(source_column_list, exclude_columns_list, return_column_list=true) -%}

    {%- if generate_hash_diff is not none -%}
        {% set generate_hash_diff = snapshot_hash_arguments(non_pk_columns_list) %}
    {%- endif -%}

    with curr as
        (
            select
            {% if generate_hash_diff is not none -%}
                {{ generate_hash_diff }} as hash_diff,
            {% endif -%}
                {{ concat_pk }} as concat_pk,
                md5(
                    coalesce(cast({{ concat_pk }} as varchar ), '') || '|' ||
                    coalesce(cast(now()::timestamp without time zone as varchar ), '')
                    ) as hash_pk,
                {{ all_columns }}
        from {{ source_relation }}
        ),
    prev as
        (
            select
                {% if generate_hash_diff is not none -%}
                    hash_diff,
                {% endif -%}
                    {{ concat_pk }} as concat_pk,
                    {{ all_columns }},
                    hash_pk,
                    deleted_flg
            from  {{ target_relation }}
            where effective_to_dttm = TO_TIMESTAMP('5999-12-31 23:59:59','yyyy/mm/dd hh24:mi:ss')
        ),
    delta_pre as
        (
        select
            {% for attr in all_columns_list -%}
                coalesce(curr.{{ attr }}, prev.{{ attr }}) as {{ attr }},
            {% endfor -%}
            {% if generate_hash_diff is not none -%}
                coalesce(curr.hash_diff, prev.hash_diff) as hash_diff,
            {% endif -%}
                prev.hash_pk as prev_hash_pk,
                curr.hash_pk as curr_hash_pk,
            case
                when
                    curr.concat_pk is null and prev.deleted_flg = 0 then 'D'
                when
                    prev.concat_pk is null then 'I'
                when
                    curr.concat_pk is not null and prev.concat_pk is not null
                    and (
                            {% if generate_hash_diff is not none -%}
                                curr.hash_diff <> prev.hash_diff or
                            {% else -%}
                            {% for attr in non_pk_columns_list -%}
                                {% if attr not in primary_key_list -%}
                                    curr.{{ attr }} <> prev.{{ attr }} or
                                    curr.{{ attr }} is null and prev.{{ attr }} is not null or
                                    curr.{{ attr }} is not null and prev.{{ attr }} is null or
                                {% endif -%}
                            {% endfor -%}
                            {% endif -%}
                                prev.deleted_flg = 1
                        ) then 'U'
                else null
            end as dlt_stat
        from curr full join prev
            on curr.concat_pk = prev.concat_pk
        )
        -- Блок для новых записей (INSERT)
        select
            {{ all_columns }},
        {% if generate_hash_diff is not none -%}
            hash_diff,
        {% endif -%}
            curr_hash_pk as hash_pk,
            CAST({{ load_id }} AS INTEGER) as load_id,
            TO_TIMESTAMP({{ date_load }}, 'yyyy/mm/dd hh24:mi:ss') as effective_from_dttm,
            TO_TIMESTAMP('5999-12-31 23:59:59', 'yyyy/mm/dd hh24:mi:ss') as effective_to_dttm,
            'I' as dlt_stat,
            0 as deleted_flg
        from delta_pre where dlt_stat = 'I'

        union all

        -- Блок для измененных записей (UPDATE)
        select
            {{ all_columns }},
        {% if generate_hash_diff is not none -%}
            hash_diff,
        {% endif -%}
            prev_hash_pk as hash_pk,
            CAST({{ load_id }} AS INTEGER) as load_id,
            TO_TIMESTAMP({{ date_load }}, 'yyyy/mm/dd hh24:mi:ss') as effective_from_dttm,
            TO_TIMESTAMP('5999-12-31 23:59:59', 'yyyy/mm/dd hh24:mi:ss') as effective_to_dttm,
            'U' as dlt_stat,
            0 as deleted_flg
        from delta_pre where dlt_stat = 'U'

        union all

        -- Блок для удаленных записей (DELETE)
        select
            {{ all_columns }},
        {% if generate_hash_diff is not none -%}
            hash_diff,
        {% endif -%}
            prev_hash_pk as hash_pk,
            CAST({{ load_id }} AS INTEGER) as load_id,
            TO_TIMESTAMP({{ date_load }}, 'yyyy/mm/dd hh24:mi:ss') as effective_from_dttm,
            TO_TIMESTAMP('5999-12-31 23:59:59', 'yyyy/mm/dd hh24:mi:ss') as effective_to_dttm,
            'D' as dlt_stat,
            1 as deleted_flg
        from delta_pre where dlt_stat = 'D'

{%- endmacro %}

------------------------------------------------------------------------------------------------------------------------


{% macro snapshot_merge_sql_dm(target_relation, source_relation) %}

    {# Обновление таблицы приёмника с добавлением новых строк + обновление effective_to_dttm. #}
    {{ return(adapter.dispatch('snapshot_merge_sql_dm')(target_relation, source_relation)) }}

{%- endmacro %}


{%- macro postgres__snapshot_merge_sql_dm(target_relation, source_relation) -%}

    {%- set pk_list = config.require('primary_key_list') -%}
    {%- set target_columns_list = adapter.get_columns_in_relation(target_relation)| list -%}
    {%- set insert_columns = get_need_columns_list(target_columns_list) -%}
    {%- set source_columns = get_need_columns_list(target_columns_list, prefix_col='s.') -%}

    update {{ target_relation }} d
    set effective_to_dttm = s.effective_from_dttm - interval '1' second
    from {{ source_relation }} s
    where 
        d.hash_pk = s.hash_pk
        and s.dlt_stat != 'I'
        and d.effective_to_dttm = TO_TIMESTAMP('5999-12-31 23:59:59','yyyy/mm/dd hh24:mi:ss');

    insert into {{ target_relation }} 
        (
            {{ insert_columns }}
        )
    select 
        {{ source_columns }}
    from {{ source_relation }} s
    where s.dlt_stat = 'I';

{%- endmacro -%}
------------------------------------------------------------------------------------------------------------------------


{% macro postgres__get_columns_in_relation(source_table_name) %}

    {# Получаем список полей таблицы. #}
    {# Для реализации через PostgresRelation. #} 

    {% set source_catalog_name = source_table_name.database %}
    {% set source_schema_name = source_table_name.schema %}
    {% set source_table_name = source_table_name.identifier %}
    
    {% set sql_query %}
        SELECT column_name
        FROM information_schema.columns
        WHERE table_catalog = '{{ source_catalog_name }}'
          AND table_schema = '{{ source_schema_name }}'
          AND table_name = '{{ source_table_name }}'
    {% endset %}

    {% set results = run_query(sql_query) %}
    
    {% if results is not none %}
        {% set columns_list = [] %}
        {% for row in results %}
            {% do columns_list.append(row[0]) %}
        {% endfor %}
        {{ return(columns_list) }}
    {% else %}
        {{ return([]) }}
    {% endif %}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro merge_tables_to_scd(target_relation, max_date, date_load, primary_key_list, source_relation=sql) %}

    {# Обновляет скд-2 таблицу: закрывает дату валидности (EFFECTIVE_TO_DTTM) тех данных, которые либо были изменены, либо удалены #}

    UPDATE {{ target_relation }} t
        SET t.EFFECTIVE_TO_DTTM = (
            SELECT s.SNAPSHOT_DATE - INTERVAL '1' SECOND
            FROM (
                SELECT *
                FROM {{ source_relation }} 
                WHERE SNAPSHOT_DATE > TO_TIMESTAMP('2001-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS.FF')
                AND DLT_STAT <> 'I'
            ) s
            WHERE t.EFFECTIVE_FROM_DTTM < s.SNAPSHOT_DATE
            AND t.ID = s.ID
        )
        WHERE EXISTS (
            SELECT 1
            FROM (
                SELECT *
                FROM {{ source_relation }} 
                WHERE SNAPSHOT_DATE > TO_TIMESTAMP('2001-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS.FF')
                AND DLT_STAT <> 'I'
            ) s
            WHERE t.EFFECTIVE_FROM_DTTM < s.SNAPSHOT_DATE
            AND t.ID = s.ID
        )
        AND t.EFFECTIVE_TO_DTTM = TO_TIMESTAMP('5999-12-31 23:59:59.000', 'YYYY-MM-DD HH24:MI:SS.FF')

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro update_meta_table(
    meta_table,
    load_id,
    i_rows,
    u_rows,
    d_rows,
    target_relation
    ) 
%} 

    {# Обновляет таблицу метаданных, где load_id совпадает с load_id, переданным в функцию #}
    
    {% call statement('update_meta') %}
        UPDATE {{ meta_table }}
            SET 
                DAG_ID = '{{ var('dag_id') }}',
                TASK_ID = '{{ var('task_id') }}',
                DAG_EXECUTION_DTTM = TO_TIMESTAMP('{{ var('dag_execution_dttm') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
                AF_RUN_QUEUED_AT = TO_TIMESTAMP('{{ var('af_run_queued_at') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
                SOURCE_NAME = 'eais',
                SUCCESS = 1,
                TABLE_NAME = '{{ target_relation.table }}',
                INSERT_ROWS = {{ i_rows }},
                UPDATE_ROWS = {{ u_rows }},
                DELETE_ROWS =  {{ d_rows }},
                SCHEMA_NAME = '{{ target_relation.schema }}'            
            WHERE LOAD_ID = {{ load_id }}
    {% endcall %}

{% endmacro %}
------------------------------------------------------------------------------------------------------------------------


{% macro insert_rows_with_flg(
    target_relation,
    exclude_columns_list,
    flags_list,
    load_id,
    max_date,
    date_load,
    primary_key_list,
    source_relation
    ) 
%}
    {# Вставляет в скд-2 таблицу строки с определенными флагами из дельта-слоя (Oracle). #}
    {# Если флаг = 'D', еще вставляет в столбец DELETED_FLG "1" вместо "0" по умолчанию #}

    {% set deleted_flg = 0 %}
    {% for flag in flags_list %}
        {% if flag == 'D' %}
            {% set deleted_flg = 1 %}
        {% endif %}
        {% call statement('insert_rows') %}
            INSERT INTO {{ target_relation }} 
                            (
                                {{ target_columns(target_relation, exclude_columns_list) }},
                                EFFECTIVE_FROM_DTTM,
                                EFFECTIVE_TO_DTTM,
                                LOAD_ID,
                                DELETED_FLG
                            )
                SELECT 
                        {{ target_columns(target_relation, exclude_columns_list) }},
                        SNAPSHOT_DATE,
                        TO_TIMESTAMP('5999-12-31 23:59:59.000', 'YYYY-MM-DD HH24:MI:SS.FF'),
                        '{{ load_id }}' AS LOAD_ID,
                        '{{ deleted_flg }}' AS DELETED_FLG
                FROM ( {{ source_relation }} )
                WHERE DLT_STAT = '{{ flag }}'
                AND SNAPSHOT_DATE > TO_TIMESTAMP('{{ max_date }}', 'YYYY-MM-DD HH24:MI:SS.FF')
        {% endcall %}
        {{ adapter.commit() }}
    {% endfor %}

{% endmacro %}