from typing import Dict
from ..storage.sqlite_store import SqliteStore
from ..utils.logger import setup_logger


class AlertManager:
    def __init__(self, store: SqliteStore):
        self.logger = setup_logger()
        self.store = store

    def raise_alert(self, event: Dict, score: float, label: str, reason: str) -> None:
        alert = {
            "event_id": event["event_id"],
            "service": event["service"],
            "status": event["status"],
            "value": event["value"],
            "region": event["region"],
            "score": score,
            "label": label,
            "reason": reason,
        }
        self.store.insert_alert(event["event_id"], score, label, reason)
        self.logger.warning("ALERT: %s", alert)
