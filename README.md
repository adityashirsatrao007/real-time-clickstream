<div align="center">

# Real-Time Clickstream Pipeline

**Kafka + Spark Structured Streaming — real-time clickstream analytics.**

> **⚡ Impact:** windowed analytics in Spark Structured Streaming · page counts, unique users and high-activity alerts from Kafka events

Apache Kafka · Spark Structured Streaming · Docker Compose

[![CI](https://github.com/adityashirsatrao007/real-time-clickstream/actions/workflows/ci.yml/badge.svg)](https://github.com/adityashirsatrao007/real-time-clickstream/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

</div>

A streaming clickstream analyzer. A producer simulates web click events into **Kafka**; a **Spark Structured Streaming** job aggregates sessions, ranks top pages, and flags anomalies in real time — with windowing, watermarking, and stateful sessionization.

## Features

- **Real-time aggregation** — page counts and unique users over sliding 10-second windows
- **Late-data handling** — watermarking + output modes for out-of-order events
- **Anomaly detection** — spike detection in events-per-user
- **One-command infra** — Kafka, Zookeeper, and Spark via Docker Compose

## Architecture

```
click_generator ──▶ Kafka topic "clicks"
                        │
                        ▼
              Spark Structured Streaming
              ├─ windowed session aggregation
              ├─ top pages ranking
              └─ anomaly detection (spike in events/user)
                        │
                        ▼
              results (console / Postgres / dashboard)
```

## Quick start

```bash
cd real-time-clickstream

# Start Kafka + Zookeeper + Spark
docker compose up -d

# Run the Spark streaming job (blocking, prints live aggregates)
docker compose run --rm spark \
  /opt/bitnami/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /app/streaming/clickstream_analytics.py

# In another terminal — simulate clickstream into Kafka
docker compose run producer python /app/producer/click_generator.py --rate 1000 --seconds 30
```

## Benchmarks

No benchmark results are published yet. The generator prints the rate it achieved
when it finishes. For the consumer side, record these from the Spark UI:

- Throughput (events per second consumed)
- p99 end-to-end latency (produce, aggregate, output)
- Rate of events dropped by the watermark

## Tests

```bash
pip install kafka-python pytest
python -m pytest tests
```

## Project layout

```
producer/      clickstream simulator (Kafka producer)
streaming/     Spark Structured Streaming job
tests/         generator tests, including a check against the Spark schema
docker-compose.yml  Kafka + Zookeeper + Spark + producer
```

## License

[MIT](LICENSE)

## Contributing

Contributions are welcome! For significant changes, please open an issue first to discuss the proposal.

1. Fork the repository and create a feature branch.
2. Make your changes (add tests where applicable).
3. Ensure the CI workflow passes.
4. Open a pull request with a clear description.

This project is released under the MIT License — see [`LICENSE`](LICENSE).
