CREATE SCHEMA IF NOT EXISTS iot.gold;

DROP TABLE IF EXISTS iot.gold.daily_report;

CREATE TABLE iot.gold.daily_report
WITH (format = 'PARQUET') AS
SELECT
    CAST(event_time AS DATE) AS event_date,
    device_id,
    metric,
    count(*) AS events_count,
    count_if(is_late) AS late_events,
    round(min(value), 2) AS min_value,
    round(max(value), 2) AS max_value,
    round(avg(value), 2) AS avg_value
FROM iot.silver.sensor_events
GROUP BY CAST(event_time AS DATE), device_id, metric
ORDER BY event_date, device_id, metric;
