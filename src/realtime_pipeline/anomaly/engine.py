import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline
from ..models.training import TrainingPipeline


class AnomalyDetector:
    def __init__(self, model: Pipeline, classifier: Pipeline):
        self.model = model
        self.classifier = classifier

    @classmethod
    def build_default(cls):
        trainer = TrainingPipeline()
        return cls(*trainer.build_pipelines())

    @staticmethod
    def _vectorize(event: dict) -> np.ndarray:
        region_map = {"us-east": 0, "us-west": 1, "eu-central": 2}
        service_map = {"payments": 0, "billing": 1, "accounts": 2}
        return np.array(
            [
                service_map.get(event["service"], 0),
                event["value"],
                region_map.get(event["region"], 0),
            ]
        ).reshape(1, -1)

    def score(self, event: dict) -> float:
        vector = self._vectorize(event)
        return float(self.model.decision_function(vector)[0])

    def predict(self, event: dict) -> dict:
        vector = self._vectorize(event)
        is_anomaly = int(self.model.predict(vector)[0] == -1)
        label = self.classifier.predict(vector)[0]
        return {
            "anomaly": bool(is_anomaly),
            "score": float(self.model.decision_function(vector)[0]),
            "label": label,
        }
