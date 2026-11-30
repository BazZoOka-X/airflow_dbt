{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DM',
        alias='CD_SKLAD',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'CD_SKLAD',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list = [
            'PARAMETR_DATA_DT',
            'GRUPPA_FINANSOVOGO_UCHETA_UUID',
            'VID_NOMENKLATURY_UUID',
            'GRUPPA_TOVAROV_NM',
            'NAPRAVLENIE_NM',
            'SKLAD_NM' 
        ],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}

SELECT  
rs.PARAMETR_DATA_DTTM::date AS PARAMETR_DATA_DT,
nfag.GRUPPA_FINANSOVOGO_UCHETA_NM, 
rs.GRUPPA_FINANSOVOGO_UCHETA_UUID,
nt.VID_NOMENKLATURY_NM,
rs.VID_NOMENKLATURY_UUID,
rs.GRUPPA_TOVAROV_NM,
rs.NAPRAVLENIE_NM,
COALESCE(dtbu.BIZNES_YUNIT_NM,
	CASE 
		WHEN nt.VID_NOMENKLATURY_NM = 'Товар (Эко-спайс)' THEN 'Эко-спайс'
		ELSE 'WOW-company'
	END 
) AS BIZNES_YUNIT_NM,
rs.SKLAD_NM,
CASE 
	WHEN rs.SKLAD_NM = 'Склад готовой продукции и СиМ' THEN 'Колизей'
	WHEN rs.SKLAD_NM IN ('Ответ.Хранение _Ледяной мир (ИП Новиков С.С.)','Ответ.Хранение _Гребенюк Обь') THEN 'Ответ.хранение'
	ELSE rs.SKLAD_NM
END AS OTCHET_SKLAD_NM,
rs.KONECHNYY_OSTATOK_PALLET_CNT
FROM {{ ref('V_DDS.OSTATKI_PALLET') }} rs 
LEFT JOIN {{ ref('V_DDS.NAPRAVLENIYA_BIZNES_YUNITY') }} dtbu 
ON rs.NAPRAVLENIE_NM = dtbu.NAPRAVLENIE_TOVARA_NM -- NAPRAVLENIETOVARA_NM
LEFT JOIN {{ ref('V_DDS.VIDY_NOMENKLATURY') }} nt 
ON rs.VID_NOMENKLATURY_UUID = nt.VID_NOMENKLATURY_UUID
LEFT JOIN {{ ref('V_DDS.GRUPPY_FIN_UCHETA_NOMENKLATURY') }} nfag 
ON rs.GRUPPA_FINANSOVOGO_UCHETA_UUID = nfag.GRUPPA_FINANSOVOGO_UCHETA_UUID
