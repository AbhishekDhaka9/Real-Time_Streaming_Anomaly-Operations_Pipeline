import json
import random
import uuid
from datetime import datetime, timezone
from typing import Iterable, Dict, Optional
from kafka import KafkaProducer
from ..config import settings


class KafkaProducerSimulator:
    def __init__(self, topic: str = settings.kafka_topic, bootstrap_servers=None):
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers or settings.bootstrap_servers
        self.producer = self._build_producer()

    def _build_producer(self) -> Optional[KafkaProducer]:
        try:
            return KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except Exception:
            return None

    def _create_event(self, event_id: Optional[str] = None, anomaly: bool = False) -> Dict:
        if event_id is None:
            event_id = str(uuid.uuid4())
        value = random.gauss(1100, 200)
        status = random.choice(["ok", "warning"])
        if anomaly:
            value = random.uniform(1800, 2600)
            status = "error"
        return {
            "event_id": event_id,
            "service": random.choice(["payments", "billing", "accounts"]),
            "status": status,
            "value": round(value, 2),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "region": random.choice(["us-east", "us-west", "eu-central"]),
        }

    def send(self, event: Dict) -> None:
        if self.producer is not None:
            self.producer.send(self.topic, value=event)
            self.producer.flush()

    def generate_events(self, count: int = 200, anomaly_rate: float = 0.06) -> Iterable[Dict]:
        for _ in range(count):
            anomaly = random.random() < anomaly_rate
            yield self._create_event(anomaly=anomaly)
