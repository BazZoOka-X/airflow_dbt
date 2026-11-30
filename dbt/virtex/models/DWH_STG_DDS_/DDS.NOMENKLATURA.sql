{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='NOMENKLATURA',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'NOMENKLATURA',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['NOMENKLATURA_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    NOMENKLATURA_UUID,
    ARTIKUL_CD,
    BRUTTO_AMT,
    EDINITSA_DLYA_OTCHETOV_NM,
    GGRTMC_DESC,
    GRTMC_DESC,
    KOLICHESTVO_KOROBOK_CNT,
    MARKA_NM,
    NAPRAVLENIE_NM,
    NETTO_AMT,
    NOMENKLATURA_NM,
    PARAMERT_NAIMENOVANIYA_NM,
    STATUS_NM,
    VID_NOMENKLATURY_UUID,
    ZAVOD_NM,
    VID_NOMENKLATURY_NM,
    OSNOVNOY_SKLAD_POSTAVKI_NM,
    OSNOVNOY_SKLAD_POSTAVKI_UUID,
    DNEY_ZAKAZA_POSTAVKI_NM,
    KRATNOST_POSTAVKI_NM,
    MINIMALNAYA_PARTIYA_NM,
    SROK_GODNOSTI_CNT,
    OSNOVNOY_POSTAVSHCHIK_NM,
    OSNOVNOY_POSTAVSHCHIK_UUID,
    OSNOVNOY_MENEDZHER_ZAKUPA_NM,
    OSNOVNOY_MENEDZHER_ZAKUPA_UUID,
    snapshot_date
from 
    {{ref('RAW.NOMENKLATURA')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')