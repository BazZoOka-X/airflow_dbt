
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_PL_VID_PRODUCTSII_PO_CM',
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
    cast(vid_productsii   as varchar(128)) as VID_PRODUCTSII,
    cast(zavod_nm   as varchar(128)) as ZAVOD_NM,
    cast(centr_masterstva   as varchar(128)) as CENTR_MASTERSTVA,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ source('ref_cs','vid_productsii_po_cm') }}