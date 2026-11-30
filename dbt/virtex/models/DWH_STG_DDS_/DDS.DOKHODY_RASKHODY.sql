{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='DOKHODY_RASKHODY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'DOKHODY_RASKHODY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['ANALITIKA1_DESC','ANALITIKA2_DESC','ANALITIKA3_DESC','ANALITIKA4_DESC','ANALITIKA5_DESC','ANALITIKA6_DESC','DOKUMENT_NM','ORGANIZATSIYA_UUID','PERIOD_DTTM','PODRAZDELENIE_UUID','STATYA_BYUDZHETA_UUID', 'VALYUTA_CD'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    ANALITIKA1_DESC,
    ANALITIKA2_DESC,
    ANALITIKA3_DESC,
    ANALITIKA4_DESC,
    ANALITIKA5_DESC,
    ANALITIKA6_DESC,
    DOKUMENT_NM,
    ORGANIZATSIYA_UUID,
    PERIOD_DTTM,
    PODRAZDELENIE_UUID,
    STATYA_BYUDZHETA_UUID,
    SUMMA_AMT,
    VALYUTA_CD,
    VID_ANALITIKI1_NM,
    VID_ANALITIKI2_NM,
    VID_ANALITIKI3_NM,
    VID_ANALITIKI4_NM,
    VID_ANALITIKI5_NM,
    VID_ANALITIKI6_NM,
    snapshot_date
from 
    {{ref('RAW.DOKHODY_RASKHODY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
