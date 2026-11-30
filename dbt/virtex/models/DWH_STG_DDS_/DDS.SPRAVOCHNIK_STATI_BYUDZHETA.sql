{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='SPRAVOCHNIK_STATI_BYUDZHETA',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'SPRAVOCHNIK_STATI_BYUDZHETA',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['STATYA_BYUDZHETA_UUID', 'PODRAZDELENIE_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    STATYA_BYUDZHETA_UUID,
    GRUPPA_NM,
    GRUPPA_UUID,
    OTVETSTVENNYY10_UUID,
    OTVETSTVENNYY1_UUID,
    OTVETSTVENNYY2_UUID,
    OTVETSTVENNYY3_UUID,
    OTVETSTVENNYY4_UUID,
    OTVETSTVENNYY5_UUID,
    OTVETSTVENNYY6_UUID,
    OTVETSTVENNYY7_UUID,
    OTVETSTVENNYY8_UUID,
    OTVETSTVENNYY9_UUID,
    PODGRUPPA_NM,
    PODGRUPPA_UUID,
    POMETKA_UDALENIYA_FLG,
    STATYA_BYUDZHETA_NM,
    PODRAZDELENIE_UUID,
    snapshot_date
from 
    {{ref('RAW.SPRAVOCHNIK_STATI_BYUDZHETA')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
