--health_metric_asc
{{
    config(
        schema = 'stg_raw',
        alias = 'HEALTH_METRICS_ASC',
        materialized = 'incremental',
        unique_key = 'snapshot_date',
        incremental_strategy = 'upsert',
        tags=['ref'],
        post_hook = "delete from {{ this }} where snapshot_date < to_date('{{ var('execution_date') }}','YYYY-MM-DD') - interval '5' day",
        meta_schema_name = 'DWH_TEST',
        meta_table_name = 'DWH_MD',
        meta = {
            'load_from_tm': '00:00',
            'load_to_tm': '23:59'
        }
    )
}}

select
    cast(nm   as varchar(128)) as NM_DESC,
    cast(nmbr as integer)       as NMBR_ID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ ref('health_metric_asc') }}