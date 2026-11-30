{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='VOZMESHCHAEMYY_NDS',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'VOZMESHCHAEMYY_NDS',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['DOKUMENT_UUID', 'NOMENKLATURA_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    DOKUMENT_UUID,
    DATA_DOKUMENTA_DTTM,
    DOKUMENT_NM,
    NOMENKLATURA_NM,
    NOMENKLATURA_UUID,
    SUMMA_NDS_AMT,
    ZAKAZ_KLIENTA_NM,
    ZAKAZ_KLIENTA_UUID,
    snapshot_date
from 
    {{ref('RAW.VOZMESHCHAEMYY_NDS')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
