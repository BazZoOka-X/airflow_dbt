{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='ZAKAZY_NA_PEREMESHCHENIE',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'ZAKAZY_NA_PEREMESHCHENIE',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['NOMENKLATURA_NM','ZAKAZ_NA_PEREMESHCHENIE_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    NOMENKLATURA_NM,
    ZAKAZ_NA_PEREMESHCHENIE_NM,
    GRUPPA_TOVAROV_NM,
    NAPRAVLENIE_NM,
    NOMENKLATURA_UUID,
    PARAMETR_DATA_DTTM,
    VES_BRUTTO_AMT,
    snapshot_date
from 
    {{ref('RAW.ZAKAZY_NA_PEREMESHCHENIE')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
