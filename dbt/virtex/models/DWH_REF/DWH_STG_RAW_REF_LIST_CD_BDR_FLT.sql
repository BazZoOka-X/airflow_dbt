--health_metric_asc
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_LIST_CD_BDR_FLT',
        materialized = 'incremental',
        unique_key = 'snapshot_date',
        tags=['ref'],
        incremental_strategy = 'upsert',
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
    cast(nm   as varchar(128)) as OBJECT_NM,
    cast(filter_type   as varchar(128)) as FLT_TYPE,
    cast(filter_column   as varchar(128)) as FLT_CLMN,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ ref('list_cd_bdr_filter') }}