{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DM',
        alias='CD_SOTRUDNIKI',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'CD_SOTRUDNIKI',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list = [
            'PERIOD_DT',
            'SOTRUDNIK_NM',
            'SOTRUDNIK_UUID' 
        ],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}

SELECT  
e.PERIOD_DTTM::date AS PERIOD_DT,
e.SOTRUDNIK_NM,
e.SOTRUDNIK_UUID,
i.FIZICHESKOE_LITSO_NM,
e.FIZICHESKOE_LITSO_UUID,
e.DOLZHNOST_NM,
e.ORG_PODRAZDELENIE_NM,
e.ORG_PODRAZDELENIE_UUID,
es.PODRAZDELENIE_NM, --подотдел из Эталона
es.PODRAZDELENIE_DLYA_PECHATI_NM,
e.PODRAZDELENIE_UUID,
es.RODITEL_NM as PODRAZDELENIE_RODITEL_NM,
es.RODITEL_UUID as PODRAZDELENIE_RODITEL_UUID,
es.BIZNES_YUNIT_NM, -- БЮ
es.BIZNES_YUNIT_DLYA_PECHATI_NM, -- БЮ сокращ.
es.BIZNES_YUNIT_UUID,
es.PRINADLEZHNOST_NM,
es.PRINADLEZHNOST_UUID,
e.MESTO_RABOTY_DESC --место
FROM {{ ref('V_DDS.SOTRUDNIKI') }} e 
LEFT JOIN {{ ref('V_DDS.STRUKTURA_PREDPRIYATIYA') }} es 
ON e.PODRAZDELENIE_UUID = es.PODRAZDELENIE_UUID
LEFT JOIN {{ ref('V_DDS.FIZICHESKIE_LITSA') }} i
ON e.FIZICHESKOE_LITSO_UUID = i.FIZICHESKOE_LITSO_UUID
UNION 
SELECT 
ev.DATA_VYGRUZKI_DTTM::date,
ev.SOTRUDNIK_NM,
'11111111-1111-1111-1111-111111111111' AS SOTRUDNIK_UUID, -- Заглушка для Вителлы
NULL,
NULL,
ev.DOLZHNOST_NM,
NULL,
NULL,
NULL,
NULL,
NULL,
NULL,
NULL,
ev.BIZNES_YUNIT_NM,
NULL,
NULL,
NULL,
NULL,
NULL
FROM {{ ref('V_DDS.SOTRUDNIKI_VITELLY') }} ev 