from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("SkyPulse-Kafka-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

topics = [
    "bsky-posts",
    "bsky-replies",
    "bsky-likes",
    "bsky-reposts"
]

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", ",".join(topics))
    .option("startingOffsets", "latest")
    .load()
)

messages = df.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("value").cast("string").alias("message")
)

query = (
    messages.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/skypulse-kafka-checkpoint")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
