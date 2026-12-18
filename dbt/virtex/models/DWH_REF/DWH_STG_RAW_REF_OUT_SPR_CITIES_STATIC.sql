
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_OUT_SPR_CITIES_STATIC',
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
    cast(city_nm   as varchar(128)) as CITY_NM,
    cast(state_nm   as varchar(128)) as STATE_NM,
    cast(citizen_cnt  as  numeric(18, 2)) as CITIZEN_CNT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ source('ref_cs', 'out_spr_cities_static')  }}