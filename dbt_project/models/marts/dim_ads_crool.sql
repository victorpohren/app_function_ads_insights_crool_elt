{{ config(materialized='table', schema='marts') }}
 
WITH stg AS (
    SELECT * FROM {{ ref('stg_ad_insights_crool') }}
),
ranked_ads AS (
    SELECT
        datasource,
        account_name,
        ad_id,
        adset_id,
        ad_group_id,
        campaign_id,
        ad_name,
        campaign,
        ad_group_name,
        adset_name,
        ROW_NUMBER() OVER (
            PARTITION BY ad_id 
            ORDER BY date DESC
        ) AS rn
    FROM stg
),
status_ads AS (
    SELECT * FROM {{ ref('stg_status_ads_crool') }}
),
status_campaign AS (
    SELECT DISTINCT
        campaign_id,
        datasource,
        effective_status,
        primary_status,
        campaign_status
    FROM {{ ref('stg_status_ads_crool') }}
)
 
SELECT
    r.datasource,
    r.ad_id,
    r.adset_id,
    r.ad_group_id,
    r.campaign_id,
    r.account_name,
    r.ad_name,
    r.campaign,
    r.ad_group_name,
    r.adset_name,
    CASE
        WHEN r.datasource = 'facebook' THEN
            CASE COALESCE(s.effective_status, sc.effective_status)
                WHEN 'ACTIVE'          THEN 'Ativo'
                WHEN 'PAUSED'          THEN 'Pausado'
                WHEN 'CAMPAIGN_PAUSED' THEN 'Pausado'
                WHEN 'ADSET_PAUSED'    THEN 'Pausado'
                WHEN 'WITH_ISSUES'     THEN 'Com Problemas'
                WHEN 'ARCHIVED'        THEN 'Arquivado'
                ELSE                        'Desconhecido'
            END
        WHEN r.datasource = 'google_ads' THEN
            CASE COALESCE(
                s.primary_status,  s.campaign_status,
                sc.primary_status, sc.campaign_status
            )
                WHEN 'ELIGIBLE' THEN 'Ativo'
                WHEN 'ENABLED'  THEN 'Ativo'
                WHEN 'LIMITED'  THEN 'Ativo Limitado'
                WHEN 'PAUSED'   THEN 'Pausado'
                ELSE                 'Desconhecido'
            END
    END AS status,
    DATEADD(hour, -3, GETUTCDATE()) AS dbt_updated_at,
    CONCAT(
        'https://adsmanager.facebook.com/adsmanager/manage/ads/edit/standalone?',
        CASE
            WHEN r.account_name = 'CROOL - UNIDADE GYN'            THEN 'act=681613530269235'
            WHEN r.account_name = 'Crool Gyn - Campanhas Internas' THEN 'act=912106317752471'
            WHEN r.account_name = 'Crool BSB - Campanhas Internas' THEN 'act=4043818849277418'
            ELSE 'act=912106317752471'
        END,
        '&business_id=304724696989389&global_scope_id=304724696989389',
        '&selected_campaign_ids=', CAST(r.campaign_id AS VARCHAR),
        '&selected_adset_ids=',    CAST(r.ad_group_id AS VARCHAR),
        '&selected_ad_ids=',       CAST(r.ad_id AS VARCHAR),
        '&sort=results~0&current_step=0'
    ) AS ads_manager_url
FROM ranked_ads r
LEFT JOIN status_ads s
    ON r.ad_id = s.ad_id
LEFT JOIN status_campaign sc
    ON r.campaign_id = sc.campaign_id
    AND r.datasource  = sc.datasource
    AND r.ad_id IS NULL
WHERE r.rn = 1