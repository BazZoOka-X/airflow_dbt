{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='GRUPPY_FIN_UCHETA_NOMENKLATURY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'GRUPPY_FIN_UCHETA_NOMENKLATURY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['GRUPPA_FINANSOVOGO_UCHETA_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    GRUPPA_FINANSOVOGO_UCHETA_UUID,
    ETO_GRUPPA_FLG,
    GRUPPA_FINANSOVOGO_UCHETA_NM,
    RODITEL_UUID,
    snapshot_date
from 
    {{ref('RAW.GRUPPY_FIN_UCHETA_NOMENKLATURY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
