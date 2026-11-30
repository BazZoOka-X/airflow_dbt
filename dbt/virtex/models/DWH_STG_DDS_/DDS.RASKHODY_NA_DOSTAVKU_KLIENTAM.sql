{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='RASKHODY_NA_DOSTAVKU_KLIENTAM',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'RASKHODY_NA_DOSTAVKU_KLIENTAM',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['ANALITIKA_UUID','DOKUMENT_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    ANALITIKA_UUID,
    DOKUMENT_NM,
    ANALITIKA_NM,
    PERIOD_DTTM,
    SOGLASHENIE_NM,
    STATYA_NM,
    STATYA_UUID,
    SUMMA_AMT,
    snapshot_date
from 
    {{ref('RAW.RASKHODY_NA_DOSTAVKU_KLIENTAM')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
