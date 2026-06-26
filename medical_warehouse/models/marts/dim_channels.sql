WITH channel_metrics AS (
    SELECT
        channel_name,
        COUNT(*) AS total_messages,
        MIN(message_date) AS first_post_date,
        MAX(message_date) AS last_post_date,
        AVG(views) AS avg_views,
        SUM(CASE WHEN has_media THEN 1 ELSE 0 END) AS total_images
    FROM {{ ref('stg_telegram_messages') }}
    GROUP BY channel_name
)

SELECT
    ROW_NUMBER() OVER (ORDER BY channel_name) AS channel_key,
    channel_name,
    total_messages,
    first_post_date,
    last_post_date,
    avg_views,
    total_images
FROM channel_metrics
