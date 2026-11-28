#!/bin/bash
set -e
cd "$(dirname "$0")/.."

run_sql() {
    docker exec z-trino trino --output-format ALIGNED --execute "$1"
}

echo "=== Docker ==="
docker compose ps
echo "=== Bronze: все доставленные события ==="
run_sql "SELECT event_id, device_id, metric, value, event_time, is_late, kafka_offset FROM iot.raw.sensor_events ORDER BY kafka_offset"
echo "=== Bronze: повторные event_id ==="
run_sql "SELECT event_id, count(*) AS deliveries FROM iot.raw.sensor_events GROUP BY event_id HAVING count(*) > 1 ORDER BY event_id"
echo "=== Silver: после дедупликации ==="
run_sql "SELECT event_id, device_id, metric, value, event_time, is_late FROM iot.silver.sensor_events ORDER BY event_time, event_id"
echo "=== Silver: дубли по event_id ==="
run_sql "SELECT event_id, count(*) AS rows_count FROM iot.silver.sensor_events GROUP BY event_id HAVING count(*) > 1"
echo "=== Поздние события ==="
run_sql "SELECT event_id, device_id, metric, event_time, processing_time FROM iot.silver.sensor_events WHERE is_late ORDER BY event_time"
echo "=== Gold: живой мониторинг ==="
run_sql "SELECT device_id, metric, event_id, value, event_time, is_late FROM iot.gold.monitoring_latest ORDER BY device_id, metric"
echo "=== Gold: точный суточный batch-отчет ==="
run_sql "SELECT * FROM iot.gold.daily_report ORDER BY event_date, device_id, metric"
echo "=== Quality gates ==="
run_sql "SELECT (SELECT count(*) FROM iot.silver.sensor_events WHERE event_id IS NULL OR event_time IS NULL) AS bad_silver_rows, (SELECT count(*) FROM iot.gold.monitoring_latest WHERE event_time IS NULL) AS bad_latest_rows"
echo "=== Снапшоты Silver ==="
run_sql "SELECT committed_at, snapshot_id, operation FROM iot.silver.\"sensor_events\$snapshots\" ORDER BY committed_at"
