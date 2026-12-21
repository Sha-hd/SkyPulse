
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    get_json_object,
    timestamp_micros,
    window,
    count,
    when
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("SkyPulse-Activity-Rate")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define the JSON structure we need
schema = StructType([
    StructField("time_us", LongType()),
    StructField("commit", StructType([
        StructField("collection", StringType()),
        StructField("operation", StringType())
    ]))
])

# 3. Read events from Kafka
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

# 4. Parse the JSON messages
parsed = (
    raw.select(
        from_json(col("value").cast("string"), schema).alias("data"),
        get_json_object(
            col("value").cast("string"),
            "$.commit.record.reply"
        ).alias("reply_info")
    )
    .select(
        col("data.time_us").alias("time_us"),
        col("data.commit.collection").alias("collection"),
        col("data.commit.operation").alias("operation"),
        col("reply_info")
    )
)

# 5. Convert event time and identify event type
events = (
    parsed
    .withColumn("event_time", timestamp_micros(col("time_us")))
    .filter(col("event_time").isNotNull())
    .filter(col("operation") == "create")
    .withColumn(
        "event_type",
        when(
            (col("collection") == "app.bsky.feed.post") &
            col("reply_info").isNotNull(),
            "replies"
        )
        .when(col("collection") == "app.bsky.feed.post", "posts")
        .when(col("collection") == "app.bsky.feed.like", "likes")
        .when(col("collection") == "app.bsky.feed.repost", "reposts")
    )
    .filter(col("event_type").isNotNull())
)

# 6. Group events into 10-second windows
activity = (
    events
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("event_type")
    )
    .agg(count("*").alias("event_count"))
)

# 7. Display the streaming results
query = (
    activity.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "/tmp/skypulse-activity-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
