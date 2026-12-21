#!/bin/bash

docker exec -d skypulse-spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/spark-apps/event_activity.py

docker exec -d skypulse-spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/spark-apps/trending_hashtags.py

docker exec -d skypulse-spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/spark-apps/trending_links.py

docker exec -d skypulse-spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/spark-apps/language_distribution.py

docker exec -d skypulse-spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/spark-apps/top_liked_posts.py

echo "All dashboard jobs submitted."
