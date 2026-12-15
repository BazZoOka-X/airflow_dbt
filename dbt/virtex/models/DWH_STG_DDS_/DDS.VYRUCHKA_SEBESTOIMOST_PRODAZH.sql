{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='VYRUCHKA_SEBESTOIMOST_PRODAZH',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'VYRUCHKA_SEBESTOIMOST_PRODAZH',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['DOKUMENT_UUID','NOMENKLATURA_UUID','SERIYA_UUID','ZAKAZ_KLIENTA_UUID','KHOZYAYSTVENNAYA_OPERATSIYA_NM','SKLAD_UUID','SOGLASHENIE_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    DOKUMENT_UUID,
    NOMENKLATURA_UUID,
    SERIYA_UUID,
    ZAKAZ_KLIENTA_UUID,
    DOKUMENT_NM,
    KHOZYAYSTVENNAYA_OPERATSIYA_NM,
    KOLICHESTVO_CNT,
    KONTRAGENT_NM,
    KONTRAGENT_UUID,
    NAPRAVLENIE_NM,
    PARTNER_UUID,
    PERIOD_DTTM,
    SEBESTOIMOST_MATERIALNAYA_AMT,
    SEBESTOIMOST_PROIZV_AMT,
    SERIYA_NM,
    SOGLASHENIE_NM,
    VYRUCHKA_AMT,
    ZAKAZ_KLIENTA_NM,
    SKLAD,
    SKLAD_UUID,
    SOGLASHENIE_UUID,
    snapshot_date,
    ORGANIZATSIYA_NM,
    ORGANIZATSIYA_UUID
from 
    {{ref('RAW.VYRUCHKA_SEBESTOIMOST_PRODAZH')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
