{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='NAPRAVLENIYA_BIZNES_YUNITY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'NAPRAVLENIYA_BIZNES_YUNITY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['NAPRAVLENIE_TOVARA_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    NAPRAVLENIE_TOVARA_NM,
    BIZNES_YUNIT_NM,
    snapshot_date
from 
    {{ref('RAW.NAPRAVLENIYA_BIZNES_YUNITY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
