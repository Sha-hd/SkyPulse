
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    get_json_object,
    timestamp_micros,
    window,
    explode,
    split,
    regexp_extract,
    lower,
    count
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS


# 1. Spark session
spark = (
    SparkSession.builder
    .appName("SkyPulse-Trending-Hashtags")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 2. InfluxDB configuration
INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG = os.getenv("INFLUX_ORG", "skypulse")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "bsky")


# 3. JSON schema
schema = StructType([
    StructField("time_us", LongType()),
    StructField("commit", StructType([
        StructField("collection", StringType()),
        StructField("operation", StringType())
    ]))
])


# 4. Read posts from Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "bsky-posts")
    .option("startingOffsets", "latest")
    .load()
)


# 5. Extract post information
parsed = raw.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    get_json_object(
        col("value").cast("string"),
        "$.commit.record.text"
    ).alias("text")
).select(
    col("data.time_us").alias("time_us"),
    col("data.commit.collection").alias("collection"),
    col("data.commit.operation").alias("operation"),
    col("text")
)


# 6. Prepare hashtags
posts = (
    parsed
    .withColumn("event_time", timestamp_micros(col("time_us")))
    .filter(col("event_time").isNotNull())
    .filter(col("collection") == "app.bsky.feed.post")
    .filter(col("operation") == "create")
    .filter(col("text").isNotNull())
)

hashtags = (
    posts
    .withColumn("word", explode(split(col("text"), r"\s+")))
    .withColumn(
        "hashtag",
        lower(regexp_extract(col("word"), r"(?i)#([\w]+)", 1))
    )
    .filter(col("hashtag") != "")
)


# 7. Count hashtags in 10-second windows
trending = (
    hashtags
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("hashtag")
    )
    .agg(count("*").alias("hashtag_count"))
)


# 8. Write each micro-batch to InfluxDB
def write_to_influx(batch_df, batch_id):

    rows = batch_df.collect()

    if not rows:
        print(f"Batch {batch_id}: No hashtag data")
        return

    points = []

    for row in rows:
        point = (
            Point("hashtag_activity")
            .tag("hashtag", row["hashtag"])
            .field("count", int(row["hashtag_count"]))
            .time(row["window"]["start"], WritePrecision.S)
        )

        points.append(point)

    with InfluxDBClient(
        url=INFLUX_URL,
        token=INFLUX_TOKEN,
        org=INFLUX_ORG
    ) as client:

        write_api = client.write_api(write_options=SYNCHRONOUS)

        write_api.write(
            bucket=INFLUX_BUCKET,
            org=INFLUX_ORG,
            record=points
        )

    print(f"Batch {batch_id}: Wrote {len(points)} hashtag records")


# 9. Start streaming
query = (
    trending.writeStream
    .outputMode("update")
    .foreachBatch(write_to_influx)
    .option(
        "checkpointLocation",
        "/tmp/skypulse-hashtags-influx-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
