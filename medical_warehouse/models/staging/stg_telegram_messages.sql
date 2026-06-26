SELECT
    message_id,
    channel_name,
    message_date,
    message_text,
    has_media,
    views,
    forwards,
    image_path,
    LENGTH(message_text) AS message_length,
    CASE WHEN has_media THEN 1 ELSE 0 END AS has_image_flag
FROM raw.telegram_messages
WHERE message_text IS NOT NULL AND message_text != ''
