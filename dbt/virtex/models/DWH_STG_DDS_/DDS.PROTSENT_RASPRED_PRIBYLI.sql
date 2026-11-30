{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='PROTSENT_RASPRED_PRIBYLI',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'PROTSENT_RASPRED_PRIBYLI',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['BIZNES_UNIT_ZAKAZCHIK','VID_PRODUKTSII'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    BIZNES_UNIT_ZAKAZCHIK,
    VID_PRODUKTSII,
    MARZHA,
    BIZNES_UNIT_ISPOLNITEL,
    PROTSENT_RATE,
    snapshot_date
from 
    {{ref('RAW.PROTSENT_RASPRED_PRIBYLI')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
