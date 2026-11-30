{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='OSTATKI_PALLET',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'OSTATKI_PALLET',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['GRUPPA_FINANSOVOGO_UCHETA_UUID','GRUPPA_TOVAROV_UUID','NAPRAVLENIE_NM','PARAMETR_DATA_DTTM','SKLAD_NM','VID_NOMENKLATURY_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    GRUPPA_FINANSOVOGO_UCHETA_UUID,
    GRUPPA_TOVAROV_UUID,
    NAPRAVLENIE_NM,
    PARAMETR_DATA_DTTM,
    SKLAD_NM,
    VID_NOMENKLATURY_UUID,
    GRUPPA_TOVAROV_NM,
    KONECHNYY_OSTATOK_PALLET_CNT,
    snapshot_date
from 
    {{ref('RAW.OSTATKI_PALLET')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
