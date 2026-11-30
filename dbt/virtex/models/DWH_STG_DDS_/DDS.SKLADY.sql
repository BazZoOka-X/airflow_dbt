{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='SKLADY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'SKLADY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['PERIOD_DT','GRUPPA','PODGRUPPA','TSENTRMASTERSTVA','BIZNESYUNIT'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    PERIOD_DT,
    GRUPPA,
    PODGRUPPA,
    TSENTRMASTERSTVA,
    BIZNESYUNIT,
    SUMMA_AMT,
    snapshot_date
from 
    {{ref('RAW.SKLADY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
