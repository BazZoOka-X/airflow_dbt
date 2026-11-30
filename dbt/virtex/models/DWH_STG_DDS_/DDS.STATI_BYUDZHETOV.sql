{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='STATI_BYUDZHETOV',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'STATI_BYUDZHETOV',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['STATYA_BYUDZHETA_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    STATYA_BYUDZHETA_UUID,
    STATYA_BYUDZHETA_NM,
    GRUPPA_NM,
    GRUPPA_UUID,
    PODGRUPPA_NM,
    PODGRUPPA_UUID,
    POMETKA_UDALENIYA_FLG,
    PRMTR_NM_PRZVL_PDSTRK,
    snapshot_date
from 
    {{ref('RAW.STATI_BYUDZHETOV')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')



