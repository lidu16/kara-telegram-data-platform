WITH date_spine AS (
    SELECT DISTINCT
        DATE(message_date) AS full_date
    FROM {{ ref('stg_telegram_messages') }}
)

SELECT
    ROW_NUMBER() OVER (ORDER BY full_date) AS date_key,
    full_date,
    EXTRACT(DAYOFWEEK FROM full_date) AS day_of_week,
    DAYNAME(full_date) AS day_name,
    EXTRACT(WEEK FROM full_date) AS week_of_year,
    EXTRACT(MONTH FROM full_date) AS month,
    MONTHNAME(full_date) AS month_name,
    EXTRACT(QUARTER FROM full_date) AS quarter,
    EXTRACT(YEAR FROM full_date) AS year,
    CASE 
        WHEN EXTRACT(DAYOFWEEK FROM full_date) IN (1, 7) THEN 1 
        ELSE 0 
    END AS is_weekend
FROM date_spine
