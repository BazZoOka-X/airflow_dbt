{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='FIZICHESKIE_LITSA',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'FIZICHESKIE_LITSA',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['FIZICHESKOE_LITSO_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    FIZICHESKOE_LITSO_UUID,
    FIZICHESKOE_LITSO_NM,
    INITSIALY_NM,
    INN_CD,
    snapshot_date
from 
    {{ref('RAW.FIZICHESKIE_LITSA')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
