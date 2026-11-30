{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='SOTRUDNIKI_VITELLY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'SOTRUDNIKI_VITELLY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['DATA_VYGRUZKI_DTTM','SOTRUDNIK_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    DATA_VYGRUZKI_DTTM,
    SOTRUDNIK_NM,
    BIZNES_YUNIT_NM,
    DOLZHNOST_NM,
    snapshot_date
from 
    {{ref('RAW.SOTRUDNIKI_VITELLY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
