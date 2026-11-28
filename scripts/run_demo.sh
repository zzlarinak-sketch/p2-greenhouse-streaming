#!/bin/bash
set -e
cd "$(dirname "$0")/.."
mkdir -p results

wait_for() {
    expected="$1"
    sql="$2"
    for i in $(seq 1 72); do
        value=$(docker exec z-trino trino --execute "$sql" 2>/dev/null | tr -d '"\n' || true)
        [ "$value" = "$expected" ] && return 0
        sleep 5
    done
    echo "Не дождался '$expected' для: $sql" >&2
    return 1
}

echo "Жду создание таблиц Spark"
wait_for "0" "SELECT count(*) FROM iot.raw.sensor_events"

echo "=== Первый запуск продюсера: 10 сообщений, 2 дубля ==="
docker compose run --rm producer
wait_for "10" "SELECT count(*) FROM iot.raw.sensor_events"
wait_for "8" "SELECT count(*) FROM iot.silver.sensor_events"
wait_for "5" "SELECT count(*) FROM iot.gold.monitoring_latest"

echo "=== Первый batch-отчет ==="
docker exec -i z-trino trino < sql/gold_report.sql

echo "=== Перезапуск Spark по checkpoint ==="
docker compose restart spark
sleep 45
wait_for "10" "SELECT count(*) FROM iot.raw.sensor_events"
wait_for "8" "SELECT count(*) FROM iot.silver.sensor_events"

echo "=== Второй запуск тех же событий: Bronze растет, Silver нет ==="
docker compose run --rm producer
wait_for "20" "SELECT count(*) FROM iot.raw.sensor_events"
wait_for "8" "SELECT count(*) FROM iot.silver.sensor_events"
wait_for "5" "SELECT count(*) FROM iot.gold.monitoring_latest"

echo "=== Повторный batch-отчет после повторной доставки ==="
docker exec -i z-trino trino < sql/gold_report.sql

bash scripts/verify.sh
