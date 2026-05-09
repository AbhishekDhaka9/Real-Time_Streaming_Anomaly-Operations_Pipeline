from typing import Callable, Dict, Iterable
from kafka import KafkaConsumer
from ..config import settings
from ..anomaly.engine import AnomalyDetector
from ..monitoring.alerts import AlertManager
from ..storage.sqlite_store import SqliteStore
from ..utils.logger import setup_logger


class KafkaConsumerWorker:
    def __init__(
        self,
        detector: AnomalyDetector,
        alert_manager: AlertManager,
        store: SqliteStore,
        topic: str = settings.kafka_topic,
        bootstrap_servers=None,
    ):
        self.detector = detector
        self.alert_manager = alert_manager
        self.store = store
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers or settings.bootstrap_servers
        self.consumer = self._build_consumer()
        self.logger = setup_logger()

    def _build_consumer(self):
        try:
            return KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                auto_offset_reset="earliest",
                value_deserializer=lambda v: v.decode("utf-8"),
            )
        except Exception:
            return None

    def process_event(self, event: Dict) -> None:
        self.store.insert_event(event)
        prediction = self.detector.predict(event)
        score = prediction["score"]
        label = prediction["label"]
        if prediction["anomaly"]:
            reason = "Anomaly model flagged the event"
            self.alert_manager.raise_alert(event, score, label, reason)
        else:
            self.logger.info(
                "Processed event %s, label=%s, score=%.4f",
                event["event_id"],
                label,
                score,
            )

    def consume_stream(self, events: Iterable[Dict]) -> None:
        for event in events:
            self.process_event(event)

    def consume_kafka(self):
        if not self.consumer:
            self.logger.warning("Kafka consumer unavailable; falling back to simulation")
            return
        for raw in self.consumer:
            self.process_event(raw.value)
