"""
Real-Time Streaming Anomaly Detection Pipeline

This script orchestrates a complete real-time anomaly detection system that:
1. Generates synthetic operations events (payments, billing, accounts)
2. Processes events through machine learning models for anomaly detection
3. Stores events and alerts in SQLite database
4. Provides comprehensive logging and monitoring
5. Generates a summary report of the pipeline execution

Author: AI Assistant
Date: May 2026
"""

import sys
from pathlib import Path
from time import sleep

# Set up the Python path to include the src directory for imports
ROOT = Path(__file__).resolve().parent
SRC_DIR = ROOT / "src"
sys.path.insert(0, str(SRC_DIR))

# Import core pipeline components
from realtime_pipeline.config import settings
from realtime_pipeline.utils.logger import setup_logger
from realtime_pipeline.models.training import TrainingPipeline
from realtime_pipeline.kafka.producer import KafkaProducerSimulator
from realtime_pipeline.kafka.consumer import KafkaConsumerWorker
from realtime_pipeline.storage.sqlite_store import SqliteStore
from realtime_pipeline.monitoring.alerts import AlertManager
from realtime_pipeline.anomaly.engine import AnomalyDetector


def main() -> None:
    """
    Main function that orchestrates the entire anomaly detection pipeline.

    This function:
    1. Initializes all pipeline components (logger, storage, models, etc.)
    2. Generates synthetic events with configurable anomaly rate
    3. Processes events through the anomaly detection system
    4. Generates and displays a comprehensive summary report
    """
    # Initialize logging system
    logger = setup_logger()

    # Initialize data storage and alert management
    store = SqliteStore(settings.db_path)
    alert_manager = AlertManager(store)

    # Initialize machine learning components
    trainer = TrainingPipeline()
    model_pipeline, classifier_pipeline = trainer.build_pipelines()
    detector = AnomalyDetector(model_pipeline, classifier_pipeline)

    # Initialize Kafka simulation components (producer and consumer)
    producer = KafkaProducerSimulator()
    consumer = KafkaConsumerWorker(detector, alert_manager, store)

    # Start the pipeline execution
    logger.info("Starting real-time streaming anomaly and operations pipeline")

    # Generate synthetic events with 8% anomaly rate
    events = producer.generate_events(count=250, anomaly_rate=0.08)

    # Process all events through the anomaly detection pipeline
    consumer.consume_stream(events)

    logger.info("Pipeline execution complete")

    # Generate comprehensive summary report
    summary_lines = []
    summary_lines.append("="*60)
    summary_lines.append("REAL-TIME STREAMING ANOMALY DETECTION PIPELINE SUMMARY")
    summary_lines.append("="*60)

    # Retrieve statistics from the database
    total_events = store.get_total_events()
    total_alerts = store.get_total_alerts()
    alerts_summary = store.get_alerts_summary()
    events_by_service = store.get_events_by_service()

    # Add key metrics to summary
    summary_lines.append(f"Total Events Processed: {total_events}")
    summary_lines.append(f"Total Anomalies Detected: {total_alerts}")
    summary_lines.append(f"Anomaly Rate: {total_alerts/total_events*100:.1f}%" if total_events > 0 else "Anomaly Rate: 0%")

    summary_lines.append("")
    summary_lines.append("Events by Service:")
    for service, count in events_by_service:
        summary_lines.append(f"  {service.capitalize()}: {count} events")

    summary_lines.append("")
    summary_lines.append("Anomaly Alerts Breakdown:")
    if alerts_summary:
        for reason, count in alerts_summary:
            summary_lines.append(f"  {reason}: {count} alerts")
    else:
        summary_lines.append("  No anomalies detected")

    summary_lines.append("")
    summary_lines.append(f"Data stored in: {settings.db_path}")
    summary_lines.append(f"Logs available at: {settings.log_path}")
    summary_lines.append("="*60)

    # Display summary on console
    for line in summary_lines:
        print(line)

    # Save summary to file for record-keeping
    with open("Output.txt", "w") as f:
        for line in summary_lines:
            f.write(line + "\n")


if __name__ == "__main__":
    main()

