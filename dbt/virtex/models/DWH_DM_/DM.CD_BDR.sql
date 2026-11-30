{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DM',
        alias='CD_BDR',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'CD_BDR',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list = [
            'PERIOD_DT',
            'VALYUTA_CD',
            'DOKUMENT_NM',
            'STATYA_BYUDZHETA_UUID',
            'ORGANIZATSIYA_UUID',
            'PODRAZDELENIE_UUID',
            'ANALITIKA1_DESC',
            'ANALITIKA2_DESC',
            'ANALITIKA3_DESC',
            'ANALITIKA4_DESC',
            'ANALITIKA5_DESC',
            'ANALITIKA6_DESC'
        ],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date'],
        drop_table = True
        )
}}

SELECT 
    iae.PERIOD_DTTM::date AS PERIOD_DT,
    iae.DOKUMENT_NM,
    iae.STATYA_BYUDZHETA_UUID,
    bi.STATYA_BYUDZHETA_NM,
    CASE
     WHEN  bi.GRUPPA_NM  IN ('Проекты ПСР (Закрытые)','Статьи бюджетов ПСР') THEN 'РАСХОДЫ НА ТЕКУЩИЕ ПРОЕКТЫ'
    ELSE bi.GRUPPA_NM END  as STATYA_BYUDZHETA_GRUPPA_NM,
    bi.PODGRUPPA_NM as STATYA_BYUDZHETA_PODGRUPPA_NM,
    iae.ORGANIZATSIYA_UUID,
    c.ORGANIZATSIYA_NM,
    c.ORG_POLNOE_NM,
    c.ORG_SOKRASHCHENNOE_NM,
    iae.PODRAZDELENIE_UUID,
    CASE
        WHEN iae.VID_ANALITIKI2_NM IN ('Подразделение проекта') THEN iae.ANALITIKA2_DESC
        ELSE es.PODRAZDELENIE_NM
    END AS PODRAZDELENIE_NM,
    iae.VALYUTA_CD,
    iae.VID_ANALITIKI1_NM,
    iae.ANALITIKA1_DESC,
    iae.VID_ANALITIKI2_NM,
    iae.ANALITIKA2_DESC,
    iae.VID_ANALITIKI3_NM,
    iae.ANALITIKA3_DESC,
    iae.VID_ANALITIKI4_NM,
    iae.ANALITIKA4_DESC,
    iae.VID_ANALITIKI5_NM,
    iae.ANALITIKA5_DESC,
    iae.VID_ANALITIKI6_NM,
    iae.ANALITIKA6_DESC,
    iae.SUMMA_AMT,
     es.BIZNES_YUNIT_DLYA_PECHATI_NM as BIZNES_YUNIT_DLYA_PECHATI_NM,
    es.PODRAZDELENIE_DLYA_PECHATI_NM as PODRAZDELENIE_DLYA_PECHATI_NM
FROM {{ ref('V_DDS.DOKHODY_RASKHODY') }} iae
    LEFT JOIN {{ ref('V_DDS.STATI_BYUDZHETOV') }} bi
ON iae.STATYA_BYUDZHETA_UUID = bi.STATYA_BYUDZHETA_UUID
    LEFT JOIN {{ ref('V_DDS.ORGANIZATSII') }} c 
ON iae.ORGANIZATSIYA_UUID = c.ORGANIZATSIYA_UUID
    LEFT JOIN {{ ref('V_DDS.STRUKTURA_PREDPRIYATIYA') }} es 
ON iae.PODRAZDELENIE_UUID = es.PODRAZDELENIE_UUID
WHERE NOT EXISTS (
        SELECT 1
        FROM dwh_v_dds.ref_list_cd_bdr_flt f
        WHERE f.flt_clmn = 'GRUPPA_NM'
          AND f.object_nm = COALESCE(bi.GRUPPA_NM, '')
    )
  AND NOT EXISTS (
        SELECT 1
        FROM dwh_v_dds.ref_list_cd_bdr_flt f
        WHERE f.flt_clmn = 'PODGRUPPA_NM'
          AND f.object_nm = COALESCE(bi.PODGRUPPA_NM, '')
    )
  AND COALESCE(bi.PODGRUPPA_NM, '') <> ''
