{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='STRUKTURA_PREDPRIYATIYA',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'STRUKTURA_PREDPRIYATIYA',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['PODRAZDELENIE_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    PODRAZDELENIE_UUID,
    BIZNES_YUNIT_DLYA_PECHATI_NM,
    BIZNES_YUNIT_NM,
    BIZNES_YUNIT_UUID,
    PODRAZDELENIE_DLYA_PECHATI_NM,
    PODRAZDELENIE_NM,
    PRINADLEZHNOST_NM,
    PRINADLEZHNOST_UUID,
    RODITEL_NM,
    RODITEL_UUID,
    snapshot_date
from 
    {{ref('RAW.STRUKTURA_PREDPRIYATIYA')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
