import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, get_json_object, timestamp_micros,
    window, count
)
from pyspark.sql import functions as F
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

spark = (
    SparkSession.builder
    .appName("SkyPulse-Top-Liked-Posts")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG = os.getenv("INFLUX_ORG", "skypulse")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "bsky")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "bsky-likes")
    .option("startingOffsets", "latest")
    .load()
)

parsed = raw.select(
    get_json_object(col("value").cast("string"), "$.time_us")
        .cast("long").alias("time_us"),
    get_json_object(col("value").cast("string"), "$.commit.operation")
        .alias("operation"),
    get_json_object(col("value").cast("string"), "$.commit.record.subject.uri")
        .alias("post_uri")
)

likes = (
    parsed
    .withColumn("event_time", timestamp_micros(col("time_us")))
    .filter(col("event_time").isNotNull())
    .filter(col("operation") == "create")
    .filter(col("post_uri").isNotNull())
)

top_likes = (
    likes
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("post_uri")
    )
    .agg(count("*").alias("likes_count"))
)

def write_to_influx(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        print(f"Batch {batch_id}: No likes")
        return

    points = []
    for row in rows:
        point = (
            Point("post_engagement")
            .tag("post_uri", row["post_uri"])
            .tag("engagement_type", "likes")
            .field("count", int(row["likes_count"]))
            .time(row["window"]["start"], WritePrecision.S)
        )
        points.append(point)

    with InfluxDBClient(
        url=INFLUX_URL,
        token=INFLUX_TOKEN,
        org=INFLUX_ORG
    ) as client:
        client.write_api(
            write_options=SYNCHRONOUS
        ).write(
            bucket=INFLUX_BUCKET,
            org=INFLUX_ORG,
            record=points
        )

    print(f"Batch {batch_id}: Wrote {len(points)} post engagement records")

query = (
    top_likes.writeStream
    .outputMode("update")
    .foreachBatch(write_to_influx)
    .option(
        "checkpointLocation",
        "/tmp/skypulse-top-liked-posts-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
