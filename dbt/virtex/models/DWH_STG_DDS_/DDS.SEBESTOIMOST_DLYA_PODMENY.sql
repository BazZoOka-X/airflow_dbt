{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='SEBESTOIMOST_DLYA_PODMENY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'SEBESTOIMOST_DLYA_PODMENY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['KHOZYAYSTVENNAYA_OPERATSIYA_NM','NOMENKLATURA_UUID','PERIOD_DT','SERIYA_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    KHOZYAYSTVENNAYA_OPERATSIYA_NM,
    NOMENKLATURA_UUID,
    PERIOD_DT,
    SERIYA_UUID,
    KOLICHESTVO_CNT,
    SEBESTOIMOST_MATERIALNAYA_AMT,
    SEBESTOIMOST_NA_EDINITSU_AMT,
    SERIYA_NM,
    snapshot_date
from 
    {{ref('RAW.SEBESTOIMOST_DLYA_PODMENY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
