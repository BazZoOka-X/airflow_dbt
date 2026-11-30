{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DM',
        alias='CD_POSTAVKI_SIM',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'CD_POSTAVKI_SIM',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list = [
            'DATA_PRIODA_DTTM', 'ZAKAZ_POSTAVSHCHIKU_NM', 'NOMENKLATURA_UUID', 'PARTNER_UUID'
    	],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}

SELECT PARAMTR_DATA_DTTM,
    DATA_PRIODA_DTTM,
    DATA_PODTVERZHDENIYA_DTTM,
    NOMENKLATURA_UUID,
    PARTNER_UUID,
    KONTRAGENT_UUID,
    ZAKAZ_POSTAVSHCHIKU_NM,
    DATA_ZAKAZA_DTTM,
    NOMENKLATURA_NM,
    TSENA_VZTS_CNT,
    STOIMOST_AMT,
    KOLICHESTVO_CNT,
    VALYUTA_ZAKAZA_NM,
    VALYUTA_VZTS_NM,
    DATA_OT_PLANOROVANIYA_DTTM,
    MENEDZHER_NM,
    TSENA_OPT_CNT,
    RAZMER_OPTOVOI_PARTII_CNT,
    PARTNER_NM,
    KONTRAGENT_NM
FROM {{ ref('V_DDS.POSTAVKI_SIM') }}
