import sqlite3
from sqlite3 import Connection
from pathlib import Path
from ..config import settings


class SqliteStore:
    def __init__(self, db_path: Path = settings.db_path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = self._connect()
        self._create_tables()

    def _connect(self) -> Connection:
        return sqlite3.connect(self.db_path, check_same_thread=False)

    def _create_tables(self) -> None:
        cursor = self.connection.cursor()
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                service TEXT,
                status TEXT,
                value REAL,
                timestamp TEXT,
                region TEXT,
                inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS alerts (
                alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT,
                score REAL,
                label TEXT,
                reason TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        self.connection.commit()

    def insert_event(self, event: dict) -> None:
        cursor = self.connection.cursor()
        cursor.execute(
            """
            INSERT OR IGNORE INTO events (event_id, service, status, value, timestamp, region)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                event["event_id"],
                event["service"],
                event["status"],
                event["value"],
                event["timestamp"],
                event["region"],
            ),
        )
        self.connection.commit()

    def insert_alert(self, event_id: str, score: float, label: str, reason: str) -> None:
        cursor = self.connection.cursor()
        cursor.execute(
            """
            INSERT INTO alerts (event_id, score, label, reason)
            VALUES (?, ?, ?, ?)
            """,
            (event_id, score, label, reason),
        )
        self.connection.commit()

    def get_total_events(self) -> int:
        cursor = self.connection.cursor()
        cursor.execute("SELECT COUNT(*) FROM events")
        return cursor.fetchone()[0]

    def get_total_alerts(self) -> int:
        cursor = self.connection.cursor()
        cursor.execute("SELECT COUNT(*) FROM alerts")
        return cursor.fetchone()[0]

    def get_alerts_summary(self) -> list:
        cursor = self.connection.cursor()
        cursor.execute("""
            SELECT reason, COUNT(*) as count
            FROM alerts
            GROUP BY reason
        """)
        return cursor.fetchall()

    def get_events_by_service(self) -> list:
        cursor = self.connection.cursor()
        cursor.execute("""
            SELECT service, COUNT(*) as count
            FROM events
            GROUP BY service
        """)
        return cursor.fetchall()
