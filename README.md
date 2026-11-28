# Практическая 2: поток датчиков без потерь и дублей

Зозуля Арина Кирилловна, БИВТ-24-АЭ-1.
Вариант 2 - Streaming vs Batch.


Полный отчет: [отчет.md](отчет.md). Исходник схемы: [architecture.drawio](architecture.drawio).

## Архитектура моего проекта

![Архитектура проекта](architecture.png)


## Итог

Собран поток:

```text
датчики теплицы -> producer -> Kafka -> Spark -> Iceberg -> Trino
```

Проверяемый сценарий:

- 10 сообщений в первом запуске;
- 2 сообщения - осознанные дубли;
- 1 событие за прошлый день;
- 1 событие пришло позже более нового по тому же датчику;
- Spark перезапускали по checkpoint;
- те же события отправили второй раз.

Результат:

- Bronze: 20 доставленных сообщений;
- Silver: 8 уникальных событий;
- Silver: 0 дублей по `event_id`;
- позднее событие ровно одно - `GH-005`;
- monitoring: 5 актуальных пар датчик + метрика;
- batch-отчет: 5 строк;
- проверки: 17/17 OK.

## Почему Kappa

Вся история остается в Bronze как журнал событий. Живой мониторинг обновляется потоком, а суточный отчет можно пересчитать из Silver заново. Поэтому не нужен второй отдельный пайплайн, как в Lambda. Это не exactly-once само по себе: Kafka и checkpoint дают at-least-once, а идемпотентность дает `MERGE` по `event_id`.

## Слои

- Bronze `iot.raw.sensor_events` - все доставки как есть, включая повторы.
- Silver `iot.silver.sensor_events` - события после дедупликации по `event_id`, с `is_late`.
- Gold `iot.gold.monitoring_latest` - последнее значение датчика и метрики.
- Gold `iot.gold.daily_report` - точный суточный отчет по `event_time`, пересчитывается отдельным SQL.

## Как повторить

Нужен Docker и примерно 6 ГБ свободной памяти для контейнеров.

```bash
cd p2-greenhouse-streaming
bash scripts/up.sh
bash scripts/run_demo.sh
bash scripts/verify.sh
```

`up.sh` скачивает jar-зависимости Spark и поднимает 6 рабочих контейнеров. Init-контейнеры завершаются с кодом 0 после настройки.

## Что пошло не сразу

- `kafka-python` 2.0.2 не завелась на Python 3.12. Заменила на `kafka-python-ng`.
- Spark сначала подписался на топик до его создания и упал с `UnknownTopicOrPartitionException`. Добавила `kafka-init`, который создает топик до запуска Spark.

## Что где

- `producer/producer.py` - набор событий с дублями и задержкой;
- `spark/streaming.py` - Bronze, дедупликация Silver и мониторинг Gold;
- `sql/gold_report.sql` - batch-отчет;
- `docker-compose.yml` - стенд;
- `scripts/` - запуск и проверки;
- `results/` - фактический вывод;
- `отчет.md` - отчет по форме.

## Ограничения

Пример учебный и маленький. В production я бы добавила Schema Registry, мониторинг Kafka lag, dead-letter topic для невалидных событий и отдельный scheduler для batch-отчета.
