{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='KLIENTY_IZ_SOGLSHENIY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'KLIENTY_IZ_SOGLSHENIY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['PARTNER_UUID','SOGLASHENIE_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select
    PARTNER_SOGL,
    PARTNER_UUID,
    MENEDZHER_SOGL,
    MENEDZHER_UUID,
    BIZNES_REGION_SOGL,
    BIZNES_REGION_UUID,
    BIZNES_REGION_RODITEL_SOGL,
    BIZNES_REGION_RODITEL_UUID,
    KANAL_SBYTA_SOGL,
    SOGLASHENIE_SOGL,
    POMETKA_UDALENIYA_SOGL,
    PARAMETR_PARTNER_NAIMENOVANIE,
    STATUS_SOGL,
    SOGLASHENIE_UUID,
    snapshot_date
from 
    {{ref('RAW.KLIENTY_IZ_SOGLSHENIY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
