{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='OTRAZHENIE_ZARPLATY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'OTRAZHENIE_ZARPLATY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['DOKUMENT_NM','DOLZHNOST_NM','FIZICHESKOE_LITSO_UUID','ORGANIZATSIYA_UUID','PODRAZDELENIE_UUID','SPOSOB_OTRAZHENIYA_ZP_NM','VID_OPERATSII_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    DOKUMENT_NM,
    DOLZHNOST_NM,
    FIZICHESKOE_LITSO_UUID,
    ORGANIZATSIYA_UUID,
    PODRAZDELENIE_UUID,
    SPOSOB_OTRAZHENIYA_ZP_NM,
    VID_OPERATSII_NM,
    FSS_NESCHASTNYESLUCHAI_AMT,
    PERIOD_DT,
    STATYA_RASKHODOV_NS_UUID,
    STATYA_RASKHODOV_UUID,
    STATYA_RASKHODOV_VZNOSY_UUID,
    SUMMA_AMT,
    VZNOSY_PO_EDINOMU_TARIFU_AMT,
    VZNOSY_VSEGO_AMT,
    snapshot_date
from 
    {{ref('RAW.OTRAZHENIE_ZARPLATY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
