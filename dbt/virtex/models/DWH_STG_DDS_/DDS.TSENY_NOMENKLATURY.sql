{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='TSENY_NOMENKLATURY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'TSENY_NOMENKLATURY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['PERIOD_DT','NOMENKLATURA_NM','NOMENKLATURA_UUID','VID_TSENI','VALYUTA'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
PERIOD_DT,
	NOMENKLATURA_NM,
	NOMENKLATURA_UUID,
	VID_TSENI,
	TSENA_AMT,
	VALYUTA,
    snapshot_date
from 
    {{ref('RAW.TSENY_NOMENKLATURY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
