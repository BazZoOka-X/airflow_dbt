{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='NDFL_AVANSOVYE',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'NDFL_AVANSOVYE',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['AVANSOVYY_OTCHET_NM','FIZICHESKOE_LITSO_UUID','STATYA_RASKHODOV_UUID','VKHOD_DOKUMENT_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    AVANSOVYY_OTCHET_NM,
    FIZICHESKOE_LITSO_UUID,
    STATYA_RASKHODOV_UUID,
    VKHOD_DOKUMENT_NM,
    PARAMETR_DATA_DTTM,
    SUMMA_AMT,
    snapshot_date
from 
    {{ref('RAW.NDFL_AVANSOVYE')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
