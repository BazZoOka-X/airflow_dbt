{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='PARTNERY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'PARTNERY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['PARTNER_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    PARTNER_UUID,
    BIZNES_REGION_NM,
    BIZNES_REGION_RODITEL_NM,
    BIZNES_REGION_RODITEL_UUID,
    BIZNES_REGION_UUID,
    KANAL_SBYTA_NM,
    KLIENT_FLG,
    KONKURENT_FLG,
    OSNOVNOY_MENEDZHER_NM,
    PARAMETR_NAIMENOVANIE_NM,
    PARTNER_NM,
    PARTNER_POLNOE_NM,
    PEREVOZCHIK_FLG,
    POSTAVSHCHIK_FLG,
    PROCHIE_OTNOSHENIYA_FLG,
    snapshot_date
from 
    {{ref('RAW.PARTNERY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
