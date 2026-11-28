"""Отправляет в Kafka набор событий с дублями, задержкой и разнобоем по времени."""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer


def make_event(event_id, device_id, metric, value, event_time):
    return {
        "event_id": event_id,
        "device_id": device_id,
        "metric": metric,
        "value": value,
        "event_time": event_time.isoformat(),
    }


def build_events(now):
    return [
        make_event("GH-001", "gh-01", "temperature", 20.1, now - timedelta(minutes=25)),
        make_event("GH-002", "gh-01", "temperature", 20.4, now - timedelta(minutes=20)),
        make_event("GH-003", "gh-01", "humidity", 61.0, now - timedelta(minutes=18)),
        make_event("GH-004", "gh-02", "temperature", 19.8, now - timedelta(minutes=15)),
        make_event("GH-004", "gh-02", "temperature", 19.8, now - timedelta(minutes=15)),
        make_event("GH-005", "gh-02", "humidity", 59.5, now - timedelta(days=1, minutes=10)),
        make_event("GH-006", "gh-02", "co2", 790.0, now - timedelta(minutes=12)),
        make_event("GH-007", "gh-02", "co2", 805.0, now - timedelta(minutes=8)),
        make_event("GH-008", "gh-02", "co2", 798.0, now - timedelta(minutes=10)),
        make_event("GH-001", "gh-01", "temperature", 20.1, now - timedelta(minutes=25)),
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="iot.greenhouse")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
    )
    now = datetime.now(timezone.utc)
    events = build_events(now)
    for number, event in enumerate(events, 1):
        producer.send(args.topic, value=event)
        print(f"[producer] {number}/{len(events)} {event['event_id']} {event['metric']} {event['event_time']}", flush=True)
        time.sleep(1)
    producer.flush()
    print(f"[producer] отправлено {len(events)} событий", flush=True)


if __name__ == "__main__":
    main()
