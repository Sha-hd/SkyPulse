import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, get_json_object, timestamp_micros,
    window, count, when
)
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

spark = (
    SparkSession.builder
    .appName("SkyPulse-Event-Activity")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG = os.getenv("INFLUX_ORG", "skypulse")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "bsky")

topics = [
    "bsky-posts",
    "bsky-replies",
    "bsky-likes",
    "bsky-reposts"
]

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", ",".join(topics))
    .option("startingOffsets", "latest")
    .load()
)

parsed = raw.select(
    col("topic"),
    get_json_object(
        col("value").cast("string"), "$.time_us"
    ).cast("long").alias("time_us"),
    get_json_object(
        col("value").cast("string"), "$.commit.operation"
    ).alias("operation")
)

events = (
    parsed
    .withColumn("event_time", timestamp_micros(col("time_us")))
    .filter(col("event_time").isNotNull())
    .filter(col("operation") == "create")
    .withColumn(
        "event_type",
        when(col("topic") == "bsky-posts", "posts")
        .when(col("topic") == "bsky-replies", "replies")
        .when(col("topic") == "bsky-likes", "likes")
        .when(col("topic") == "bsky-reposts", "reposts")
    )
    .filter(col("event_type").isNotNull())
)

activity = (
    events
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("event_type")
    )
    .agg(count("*").alias("event_count"))
)

def write_to_influx(batch_df, batch_id):
    rows = batch_df.collect()

    if not rows:
        print(f"Batch {batch_id}: No activity data")
        return

    points = []

    for row in rows:
        point = (
            Point("event_activity")
            .tag("event_type", row["event_type"])
            .field("count", int(row["event_count"]))
            .time(row["window"]["start"], WritePrecision.S)
        )
        points.append(point)

    with InfluxDBClient(
        url=INFLUX_URL,
        token=INFLUX_TOKEN,
        org=INFLUX_ORG
    ) as client:
        write_api = client.write_api(
            write_options=SYNCHRONOUS
        )
        write_api.write(
            bucket=INFLUX_BUCKET,
            org=INFLUX_ORG,
            record=points
        )

    print(f"Batch {batch_id}: Wrote {len(points)} activity records")

query = (
    activity.writeStream
    .outputMode("update")
    .foreachBatch(write_to_influx)
    .option(
        "checkpointLocation",
        "/tmp/skypulse-event-activity-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
