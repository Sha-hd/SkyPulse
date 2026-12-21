import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    get_json_object,
    timestamp_micros,
    window,
    explode,
    regexp_extract,
    lower,
    count,
    from_json,
    expr,
    when,
    size,
    lit,
    flatten,
    transform,
    filter as array_filter
)
from pyspark.sql.types import (
    ArrayType,
    StructType,
    StructField,
    StringType
)

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS


# ==========================================
# 1. Spark Session
# ==========================================

spark = (
    SparkSession.builder
    .appName("SkyPulse-Trending-Links")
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
# 3. Bluesky Facets Schema
# ==========================================

facet_schema = ArrayType(
    StructType([
        StructField(
            "features",
            ArrayType(
                StructType([
                    StructField("$type", StringType(), True),
                    StructField("uri", StringType(), True)
                ])
            ),
            True
        )
    ])
)


# ==========================================
# 4. Read Posts from Kafka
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
# 5. Parse Kafka JSON Events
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

    get_json_object(
        col("value").cast("string"),
        "$.commit.record.text"
    ).alias("text"),

    from_json(
        get_json_object(
            col("value").cast("string"),
            "$.commit.record.facets"
        ),
        facet_schema
    ).alias("facets")
)


# ==========================================
# 6. Filter Valid Posts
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
    .filter(col("text").isNotNull())
)


# ==========================================
# 7. Extract Links from Bluesky Facets
# ==========================================

posts_with_facets = posts.withColumn(
    "link_features",
    flatten(
        transform(
            col("facets"),
            lambda facet: facet.getField("features")
        )
    )
)

posts_with_facets = posts_with_facets.withColumn(
    "facet_urls",
    transform(
        array_filter(
            col("link_features"),
            lambda feature:
                feature.getField("$type")
                == lit("app.bsky.richtext.facet#link")
        ),
        lambda feature: feature.getField("uri")
    )
)


# ==========================================
# 8. Regex Fallback
# ==========================================

posts_with_urls = posts_with_facets.withColumn(
    "regex_urls",
    expr(
        r"""regexp_extract_all(
            text,
            '(?i)https?://[^\\s<>"]+',
            0
        )"""
    )
)


# ==========================================
# 9. Combine Facets and Regex
# ==========================================

links = (
    posts_with_urls
    .withColumn(
        "urls",
        when(
            size(col("facet_urls")) > 0,
            col("facet_urls")
        ).otherwise(
            col("regex_urls")
        )
    )
    .withColumn(
        "url",
        explode(col("urls"))
    )
    .withColumn(
        "domain",
        lower(
            regexp_extract(
                col("url"),
                r"(?i)^https?://(?:www\.)?([^/:?#]+)",
                1
            )
        )
    )
    .filter(col("domain") != "")
)


# ==========================================
# 10. Calculate Trending Domains
# ==========================================

trending = (
    links
    .withWatermark("event_time", "1 minute")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("domain")
    )
    .agg(
        count("*").alias("link_count")
    )
)


# ==========================================
# 11. Write Results to InfluxDB
# ==========================================

def write_to_influx(batch_df, batch_id):

    rows = batch_df.collect()

    if not rows:
        print(f"Batch {batch_id}: No link data")
        return

    points = []

    for row in rows:

        point = (
            Point("link_activity")
            .tag("domain", row["domain"])
            .field("count", int(row["link_count"]))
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
        f"Wrote {len(points)} link records"
    )


# ==========================================
# 12. Start Streaming Query
# ==========================================

query = (
    trending.writeStream
    .outputMode("update")
    .foreachBatch(write_to_influx)
    .option(
        "checkpointLocation",
        "/tmp/skypulse-links-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
