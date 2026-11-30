{% macro get_incremental_upsert_sql(args_dict, date_column) %}
    {%- set parallel = config.get('parallel', none) -%}
    {% set meta_table = config.require('meta_schema_name') + '.' + config.require('meta_table_name') %}
    {% set date_column = config.get('snapshot_date_column', default = 'SNAPSHOT_DATE') %}
    {% set pk = config.require('unique_key') %}
    {%- set dest_columns = args_dict["dest_columns"] -%}
    {%- set temp_relation = args_dict["temp_relation"] -%}
    {%- set target_relation = args_dict["target_relation"] -%}
    {%- set dest_cols_csv = ", ".join(dest_columns) -%}
    {%- set unique_key = args_dict["unique_key"] -%}
    {% set load_id = args_dict["load_id"] %}
    {% set del_total = 0 %}
    {% set ins_total = 0 %}

    {% do log("DEBUG: " ~ dest_columns ~ ", " ~ (dest_columns | map(attribute="name"))  ~ ", "   ~ (dest_columns | map(attribute="name") | list)  ~ ", " ~ get_quoted_csv(dest_columns | map(attribute="name"))) %}
    
    {%- if unique_key  -%}
    
        {% set query_get_del_cnt %}
            select count(*) from {{ target_relation }}
            where ({{ unique_key }}) in (
                select ({{ unique_key }})
                from {{ temp_relation }}
            )
        {% endset %}
        {% set del_cnt = run_query(query_get_del_cnt) %}
        {% set del_total = del_cnt.columns[0].values()[0] %}

        {% set delete_rows %}
            delete
            from {{ target_relation }}
            where ({{ unique_key }}) in (
            select ({{ unique_key }})
            from {{ temp_relation }}
            )
        {% endset %}
        {% do run_query(delete_rows) %}

    {%- endif %}

    {% set query_get_ins_cnt %}
        select count(*) from {{ temp_relation }}
    {% endset %}
    {% set ins_cnt = run_query(query_get_ins_cnt) %}
    {% set ins_total = ins_cnt.columns[0].values()[0] %}    

    INSERT {% if parallel %} /*+PARALLEL({{ parallel }})*/ {% endif %} INTO {{ target_relation }} ({{ dest_cols_csv }})
    (
       SELECT {{ dest_cols_csv }}
       FROM {{ temp_relation }}
    )

    {% set insert_meta %}
        UPDATE DWH_MD.TASK_LOAD_STAT_DATA
                    SET DAG_ID = '{{ var('dag_id') }}',
                        TASK_ID = '{{ var('task_id') }}',
                        DAG_EXECUTION_DTTM = TO_TIMESTAMP('{{ var('execution_date') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
                        AF_RUN_QUEUED_AT = TO_TIMESTAMP('{{ var('af_run_queued_at') }}', 'YYYY-MM-DD HH24:MI:SS.FF'),
                        SOURCE_NAME = 'eais',
                        SUCCESS = 1,
                        TABLE_NAME = '{{ target_relation.table }}',
                        INSERT_ROWS = {{ins_total}},
                        UPDATE_ROWS = 0,
                        DELETE_ROWS = {{del_total}},
                        SCHEMA_NAME = '{{ target_relation.schema }}'
                    WHERE LOAD_ID = {{ load_id }}
    {% endset %}

    {% do run_query(insert_meta) %}
{% endmacro %}
