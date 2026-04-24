{{ config(materialized='table', schema='marts') }}

WITH stg AS (
    SELECT * FROM {{ ref('stg_ad_insights_crool') }}
)

SELECT
    id,
    account_name,
    date,
    datasource,
    campaign_id,
    campaign,
    ad_group_id,
    ad_group_name,
    ad_id,
    ad_name,
    spend,
    clicks,
    impressions,
    status,
    -- Regra de Leads (mesma do Power Query)
    ISNULL(msg_conv_7d, ISNULL(conversions, 0)) as leads,
    -- Regra de Tipo de Campanha
    CASE
        WHEN UPPER(campaign) LIKE '%CONTRATA%'    THEN 'Contratação'
        WHEN UPPER(campaign) LIKE '%ENGAJAMENTO%' THEN 'Engajamento'
        WHEN UPPER(campaign) LIKE '%BSB%'         THEN 'BSB'
        WHEN UPPER(campaign) LIKE '%PROTHEO%'     THEN 'Protheo'
        WHEN UPPER(campaign) LIKE '%ALCANCE%'     THEN 'Alcance'
        ELSE 'Outros'
    END as tipo_campanha,
    -- Coluna de Auditoria (Horário da transformação)
    DATEADD(hour, -3, GETUTCDATE()) as dbt_updated_at
FROM stg