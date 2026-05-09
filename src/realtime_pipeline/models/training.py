import random
import uuid
from datetime import datetime, timezone
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from ..config import settings


class TrainingPipeline:
    services = ["payments", "billing", "accounts"]
    statuses = ["ok", "warning", "error"]
    regions = ["us-east", "us-west", "eu-central"]

    def __init__(self) -> None:
        self.sample_count = settings.synthetic_sample_count

    def _generate_record(self, anomaly: bool = False) -> dict:
        value = random.gauss(1200, 250)
        status = random.choice(self.statuses)
        if anomaly:
            value = random.uniform(1800, 2800)
            status = "error"
        return {
            "event_id": str(uuid.uuid4()),
            "service": random.choice(self.services),
            "status": status,
            "value": round(value, 2),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "region": random.choice(self.regions),
            "anomaly": anomaly,
        }

    def _build_dataframe(self) -> pd.DataFrame:
        rows = []
        for _ in range(self.sample_count):
            rows.append(self._generate_record(anomaly=False))
        for _ in range(int(self.sample_count * 0.06)):
            rows.append(self._generate_record(anomaly=True))
        return pd.DataFrame(rows)

    def _vectorize(self, df: pd.DataFrame) -> np.ndarray:
        service_map = {"payments": 0, "billing": 1, "accounts": 2}
        region_map = {"us-east": 0, "us-west": 1, "eu-central": 2}
        x = np.column_stack(
            [
                df["service"].map(service_map).astype(float),
                df["value"].astype(float),
                df["region"].map(region_map).astype(float),
            ]
        )
        return x

    def build_pipelines(self):
        df = self._build_dataframe()
        x = self._vectorize(df)
        y = df["anomaly"].astype(int).values

        isolation_pipeline = Pipeline(
            [
                ("scaler", StandardScaler()),
                ("isolation", IsolationForest(n_estimators=100, contamination=0.06, random_state=42)),
            ]
        )
        isolation_pipeline.fit(x)

        classifier_pipeline = Pipeline(
            [
                ("scaler", StandardScaler()),
                ("classifier", RandomForestClassifier(n_estimators=100, random_state=42)),
            ]
        )
        classifier_pipeline.fit(x, y)
        return isolation_pipeline, classifier_pipeline
