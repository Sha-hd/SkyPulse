import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    get_json_object,
    from_json,
    timestamp_micros,
    window,
    explode,
    count,
    when,
    size,
    lit
)
from pyspark.sql.types import ArrayType, StringType

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS


# ==========================================
# 1. Spark Session
# ==========================================

spark = (
    SparkSession.builder
    .appName("SkyPulse-Language-Distribution")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 2. InfluxDB Configuration
# ==========================================

INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG = os.getenv("INFLUX_ORG", "skypulse")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "bsky")


# ==========================================
# 3. Read Posts from Kafka
# ==========================================

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "bsky-posts")
    .option("startingOffsets", "latest")
    .load()
)


# ==========================================
# 4. Parse Events
# ==========================================

parsed = raw.select(
    get_json_object(
        col("value").cast("string"),
        "$.time_us"
    ).cast("long").alias("time_us"),

    get_json_object(
        col("value").cast("string"),
        "$.commit.collection"
    ).alias("collection"),

    get_json_object(
        col("value").cast("string"),
        "$.commit.operation"
    ).alias("operation"),

    from_json(
        get_json_object(
            col("value").cast("string"),
            "$.commit.record.langs"
        ),
        ArrayType(StringType())
    ).alias("langs")
)


# ==========================================
# 5. Filter Valid Posts
# ==========================================

posts = (
    parsed
    .withColumn(
        "event_time",
        timestamp_micros(col("time_us"))
    )
    .filter(col("event_time").isNotNull())
    .filter(col("collection") == "app.bsky.feed.post")
    .filter(col("operation") == "create")
)


# ==========================================
# 6. Extract Languages
# ==========================================

posts_with_languages = posts.withColumn(
    "languages",
    when(
        col("langs").isNotNull() & (size(col("langs")) > 0),
        col("langs")
    ).otherwise(
        lit(["unknown"])
    )
)

language_events = posts_with_languages.withColumn(
    "language",
    explode(col("languages"))
)


# ==========================================
# 7. Calculate Language Distribution
# ==========================================

language_counts = (
    language_events
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("language")
    )
    .agg(
        count("*").alias("post_count")
    )
)


# ==========================================
# 8. Write Results to InfluxDB
# ==========================================

def write_to_influx(batch_df, batch_id):

    rows = batch_df.collect()

    if not rows:
        print(f"Batch {batch_id}: No language data")
        return

    points = []

    for row in rows:

        point = (
            Point("language_activity")
            .tag("language", row["language"])
            .field("count", int(row["post_count"]))
            .time(
                row["window"]["start"],
                WritePrecision.S
            )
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

    print(
        f"Batch {batch_id}: "
        f"Wrote {len(points)} language records"
    )


# ==========================================
# 9. Start Streaming Query
# ==========================================

query = (
    language_counts.writeStream
    .outputMode("update")
    .foreachBatch(write_to_influx)
    .option(
        "checkpointLocation",
        "/tmp/skypulse-language-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
