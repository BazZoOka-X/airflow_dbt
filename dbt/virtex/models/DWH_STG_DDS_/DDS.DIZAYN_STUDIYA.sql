{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='DIZAYN_STUDIYA',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'DIZAYN_STUDIYA',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['BIZNES_YUNIT_NM','DATA_VYGRUZKI_DTTM','KTO_OTRABOTAL_NM','KTO_ZAKAZAL_NM','VID_RABOTY_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    BIZNES_YUNIT_NM,
    DATA_VYGRUZKI_DTTM,
    KTO_OTRABOTAL_NM,
    KTO_ZAKAZAL_NM,
    VID_RABOTY_NM,
    KOLICHESTVO_SKU_AMT,
    NA_OPLATU_PO_ZAYAVKE_AMT,
    STOIMOST_AMT,
    ZAYAVKA_NM,
    snapshot_date
from 
    {{ref('RAW.DIZAYN_STUDIYA')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
