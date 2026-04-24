SELECT
    TRIM([ad_id]) AS ad_id,
    TRIM([campaign_id]) AS campaign_id,
    TRIM([datasource]) AS datasource,
    TRIM([effective_status]) AS effective_status,
    TRIM([primary_status]) AS primary_status,
    TRIM([campaign_status]) AS campaign_status
FROM raw_ads.tb_status_ads