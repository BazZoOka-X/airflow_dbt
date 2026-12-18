
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_HEALTH_METRICS_MANUAL_MEASURES',
        materialized = 'incremental',
        tags=['ref'],
        unique_key = 'snapshot_date',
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
    cast(comment   as TEXT) as COMMENT,
    cast(measure_nm   as varchar(128)) as MEASURE_NM,
    cast( "value"   as numeric(18, 2)) as MEASURE_VALUE,
    cast(measure_type   as varchar(128)) as MEASURE_TYPE,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ source('ref_cs', 'health_metrics_manual_measures')  }}