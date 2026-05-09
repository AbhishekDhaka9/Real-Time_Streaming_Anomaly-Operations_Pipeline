# Real-Time Streaming Anomaly & Operations Pipeline

A structured Python project demonstrating a Kafka-style real-time pipeline for operational monitoring, anomaly detection, and alerting.

## Project structure

- `main.py` — entrypoint for simulation and pipeline orchestration
- `src/realtime_pipeline/config.py` — shared settings and constants
- `src/realtime_pipeline/kafka/producer.py` — event generation and Kafka producer wrapper
- `src/realtime_pipeline/kafka/consumer.py` — stream consumer and event processor
- `src/realtime_pipeline/anomaly/engine.py` — isolation forest anomaly detection and classifier fusion
- `src/realtime_pipeline/models/training.py` — synthetic stream training data and model builder
- `src/realtime_pipeline/monitoring/alerts.py` — structured alert creation and logging
- `src/realtime_pipeline/storage/sqlite_store.py` — SQLite persistence for events and alerts
- `src/realtime_pipeline/utils/logger.py` — logger setup for console and rolling file output

## Installation

```bash
pip install -r requirements.txt
```

## Run

```bash
python main.py
```

## Notes

- Simulation uses synthetic operational events and anomaly injection.
- The pipeline can be extended to real Kafka brokers by configuring `BOOTSTRAP_SERVERS` in `src/realtime_pipeline/config.py`.
- SQLite storage persists ingested events and generated alerts.
