from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
DATA_TOPIC = "operations-events"
BOOTSTRAP_SERVERS = ["localhost:9092"]
DB_PATH = ROOT_DIR / "data" / "operations_events.db"
LOG_PATH = ROOT_DIR / "logs" / "pipeline.log"
EVENT_SCHEMA = ["event_id", "service", "status", "value", "timestamp", "region"]
ANOMALY_DETECTION_THRESHOLD = 0.5
SYNTHETIC_SAMPLE_COUNT = 2000

class Settings:
    def __init__(self):
        self.root_dir = ROOT_DIR
        self.kafka_topic = DATA_TOPIC
        self.bootstrap_servers = BOOTSTRAP_SERVERS
        self.db_path = DB_PATH
        self.log_path = LOG_PATH
        self.event_schema = EVENT_SCHEMA
        self.anomaly_threshold = ANOMALY_DETECTION_THRESHOLD
        self.synthetic_sample_count = SYNTHETIC_SAMPLE_COUNT

settings = Settings()
