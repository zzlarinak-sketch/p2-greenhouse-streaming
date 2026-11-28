"""Kafka -> Bronze append-only -> Silver dedup -> Gold monitoring_latest."""
import math

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, expr, from_json, to_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

TOPIC = "iot.greenhouse"
RAW_TABLE = "iot.raw.sensor_events"
SILVER_TABLE = "iot.silver.sensor_events"
LATEST_TABLE = "iot.gold.monitoring_latest"
METRICS = ("temperature", "humidity", "co2")

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("metric", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("event_time", StringType(), True),
])

spark = (SparkSession.builder
         .appName("p2-greenhouse-kappa")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS iot.raw")
spark.sql("CREATE NAMESPACE IF NOT EXISTS iot.silver")
spark.sql("CREATE NAMESPACE IF NOT EXISTS iot.gold")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
        event_id STRING, device_id STRING, metric STRING, value DOUBLE,
        event_time TIMESTAMP, processing_time TIMESTAMP, is_late BOOLEAN,
        payload STRING, kafka_partition INT, kafka_offset BIGINT
    ) USING iceberg
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
        event_id STRING, device_id STRING, metric STRING, value DOUBLE,
        event_time TIMESTAMP, processing_time TIMESTAMP, is_late BOOLEAN,
        kafka_partition INT, kafka_offset BIGINT
    ) USING iceberg
    TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='snappy')
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {LATEST_TABLE} (
        device_id STRING, metric STRING, event_id STRING, value DOUBLE,
        event_time TIMESTAMP, processing_time TIMESTAMP, is_late BOOLEAN
    ) USING iceberg
    TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='snappy')
""")

raw_stream = (spark.readStream
              .format("kafka")
              .option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false")
              .load())

events = (raw_stream
          .selectExpr("CAST(value AS STRING) AS json", "partition", "offset")
          .select(from_json(col("json"), EVENT_SCHEMA).alias("event"),
                  col("json"), col("partition"), col("offset"))
          .select(
              col("event.event_id").alias("event_id"),
              col("event.device_id").alias("device_id"),
              col("event.metric").alias("metric"),
              col("event.value").alias("value"),
              to_timestamp(col("event.event_time")).alias("event_time"),
              current_timestamp().alias("processing_time"),
              col("json").alias("payload"),
              col("partition").alias("kafka_partition"),
              col("offset").alias("kafka_offset"),
          )
          .withColumn("is_late", col("event_time") < expr("current_timestamp() - interval 30 minutes")))


def validate(row):
    if not row["event_id"] or not row["device_id"] or row["event_time"] is None:
        raise ValueError(f"Событие нарушает обязательные поля: {row}")
    if row["metric"] not in METRICS or not math.isfinite(row["value"]):
        raise ValueError(f"Событие нарушает контракт метрики: {row}")


def apply_batch(batch_df, epoch_id):
    rows = batch_df.collect()
    if not rows:
        return
    for row in rows:
        validate(row)

    local = spark.createDataFrame(rows, schema=batch_df.schema)
    local.writeTo(RAW_TABLE).append()

    first_by_id = {}
    for row in sorted(rows, key=lambda item: item["kafka_offset"]):
        first_by_id.setdefault(row["event_id"], row)
    unique_rows = list(first_by_id.values())
    unique = spark.createDataFrame(unique_rows, schema=batch_df.schema)
    unique.createOrReplaceTempView("incoming_events")
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS t
        USING incoming_events AS s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT
            (event_id, device_id, metric, value, event_time, processing_time,
             is_late, kafka_partition, kafka_offset)
        VALUES
            (s.event_id, s.device_id, s.metric, s.value, s.event_time, s.processing_time,
             s.is_late, s.kafka_partition, s.kafka_offset)
    """)

    latest_rows = {}
    for row in unique_rows:
        key = (row["device_id"], row["metric"])
        old = latest_rows.get(key)
        if old is None or (row["event_time"], row["kafka_offset"]) > (old["event_time"], old["kafka_offset"]):
            latest_rows[key] = row
    latest = spark.createDataFrame(list(latest_rows.values()), schema=batch_df.schema)
    latest.createOrReplaceTempView("incoming_latest")
    spark.sql(f"""
        MERGE INTO {LATEST_TABLE} AS t
        USING incoming_latest AS s
        ON t.device_id = s.device_id AND t.metric = s.metric
        WHEN MATCHED AND s.event_time > t.event_time THEN UPDATE SET
            t.event_id = s.event_id, t.value = s.value, t.event_time = s.event_time,
            t.processing_time = s.processing_time, t.is_late = s.is_late
        WHEN NOT MATCHED THEN INSERT
            (device_id, metric, event_id, value, event_time, processing_time, is_late)
        VALUES
            (s.device_id, s.metric, s.event_id, s.value, s.event_time,
             s.processing_time, s.is_late)
    """)
    print(f"[stream] batch {epoch_id}: получено {len(rows)}, уникальных {len(unique_rows)}", flush=True)


query = (events.writeStream
         .foreachBatch(apply_batch)
         .outputMode("append")
         .option("checkpointLocation", "/opt/spark/checkpoint")
         .trigger(processingTime="5 seconds")
         .start())
print("[stream] поток запущен", flush=True)
query.awaitTermination()
