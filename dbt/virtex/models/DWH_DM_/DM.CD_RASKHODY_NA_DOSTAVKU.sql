{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DM',
        alias='CD_RASKHODY_NA_DOSTAVKU',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'CD_RASKHODY_NA_DOSTAVKU',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list = [
            'DOKUMENT_NM',
            'ANALITIKA_UUID' 
        ],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}

SELECT 
de.PERIOD_DTTM::date as PERIOD_DT,
de.DOKUMENT_NM,
de.STATYA_NM,
de.STATYA_UUID,
de.ANALITIKA_NM,
de.ANALITIKA_UUID,
de.SOGLASHENIE_NM,
abbu.BIZNES_YUNIT_NM as BIZNES_YUNIT_NM,
de.SUMMA_AMT
FROM {{ ref('V_DDS.RASKHODY_NA_DOSTAVKU_KLIENTAM') }} de 
LEFT JOIN {{ ref('V_DDS.SOGLASHENIYA_PO_BYU') }} abbu 
ON LEFT(de.SOGLASHENIE_NM,10)  = abbu.SOGLASHENIE_NM