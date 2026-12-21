# SkyPulse – Real-Time Bluesky Data Pipeline

SkyPulse is a Big Data Engineering project that collects and processes real-time social media events from the Bluesky Jetstream firehose.

## Architecture

Bluesky Jetstream → Python Producer → Apache Flume → Apache Kafka → HDFS / Apache Spark → InfluxDB → Grafana

## Technologies

- **Python:** Real-time data ingestion.
- **Apache Flume:** Data collection and routing.
- **Apache Kafka:** Distributed event streaming.
- **HDFS:** Distributed data storage.
- **Apache Spark:** Stream processing and analytics.
- **InfluxDB:** Time-series metrics storage.
- **Grafana:** Real-time monitoring and dashboards.
- **Docker Compose:** Container orchestration.

## Analytics

The project processes Bluesky events to explore:

- Event activity and rates.
- Trending hashtags and links.
- Language distribution.
- Top liked posts.
- Likes and reposts activity.

## Repository Structure

- `producer/` – Python ingestion scripts.
- `flume/` – Flume configurations and custom interceptor.
- `streaming/` – Spark streaming analytics jobs.
- `docker-compose.yml` – Container services configuration.
- `.env.example` – Environment variables template.

## Setup

1. Clone the repository.
2. Create your `.env` file based on `.env.example`.
3. Configure the required environment variables.
4. Start the required Docker Compose services using their profiles.

**Note:** This project is intended for learning and portfolio demonstration.
