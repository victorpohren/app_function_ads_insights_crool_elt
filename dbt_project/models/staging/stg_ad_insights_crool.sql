SELECT
    [id],
    TRIM([account_name])                                            AS account_name,
    TRY_CAST([date] AS DATE)                                        AS date,
    TRIM([datasource])                                              AS datasource,
    TRIM([campaign_id])                                             AS campaign_id,
    TRIM([campaign])                                                AS campaign,
    TRIM([ad_group_id])                                             AS ad_group_id,
    TRIM([adset_id])                                                AS adset_id,
    TRIM([ad_group_name])                                           AS ad_group_name,
    TRIM([adset_name])                                              AS adset_name,

    -- Substitui None/nan do ad_id pelo campaign_id (campanhas PMax)
    COALESCE(
        NULLIF(NULLIF(TRIM([ad_id]), 'nan'), 'None'),
        NULLIF(NULLIF(TRIM([campaign_id]), 'nan'), 'None')
    )                                                               AS ad_id,

    TRIM([ad_name])                                                 AS ad_name,
    TRIM([status])                                                  AS status,
    TRY_CAST(REPLACE([spend], ',', '.')       AS DECIMAL(18,4))    AS spend,
    TRY_CAST(REPLACE([clicks], ',', '.')      AS DECIMAL(18,2))    AS clicks,
    TRY_CAST(REPLACE([impressions], ',', '.') AS DECIMAL(18,2))    AS impressions,
    TRY_CAST(
        NULLIF(NULLIF(TRIM([actions_onsite_conversion_messaging_conversation_started_7d]), 'nan'), 'None')
    AS DECIMAL(18,2))                                               AS msg_conv_7d,
    TRY_CAST(
        NULLIF(NULLIF(TRIM([conversions]), 'nan'), 'None')
    AS DECIMAL(18,2))                                               AS conversions,
    TRY_CAST([updated_at] AS DATETIME)                              AS updated_at

FROM raw_ads.tb_ad_insights
WHERE [id] IS NOT NULL