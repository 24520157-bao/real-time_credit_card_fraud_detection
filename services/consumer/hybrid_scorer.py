import json
import math

import joblib
import numpy as np

FEATURE_COLS = [f"V{i}" for i in range(1, 29)] + ["Amount"]


def _to_finite_float(val) -> float:
    if val is None:
        return 0.0
    f = float(val)
    return f if math.isfinite(f) else 0.0


class HybridScorer:
    def __init__(self, if_model_path: str, threshold_path: str):
        self.pipe = joblib.load(if_model_path)
        with open(threshold_path, encoding="utf-8") as f:
            cfg = json.load(f)
        self.threshold: float = float(cfg["threshold"])
        self.anomaly_threshold: float = float(cfg["anomaly_threshold"])

    def score_anomaly_batch(self, rows) -> np.ndarray:
        """Nhận list[dict] hoặc pandas.DataFrame có 29 cột FEATURE_COLS; trả về float trong (0, 1]."""
        if rows is None or len(rows) == 0:
            return np.empty(0, dtype=float)

        if hasattr(rows, "columns"):
            X = rows[FEATURE_COLS].fillna(0.0).to_numpy(dtype=float)
            X = np.nan_to_num(X, nan=0.0, posinf=0.0, neginf=0.0)
        else:
            X = np.array(
                [[_to_finite_float(r.get(c)) for c in FEATURE_COLS] for r in rows],
                dtype=float,
            )

        scaler = self.pipe.named_steps["scaler"]
        clf = self.pipe.named_steps["iforest"]
        scores = -clf.score_samples(scaler.transform(X))
        return np.asarray(scores, dtype=float)

    def classify(self, fraud_score: float, anomaly_score: float) -> dict:
        fraud_score = float(fraud_score)
        anomaly_score = float(anomaly_score)
        is_anomaly = anomaly_score >= self.anomaly_threshold

        if fraud_score >= self.threshold:
            return {
                "prediction": 1,
                "is_anomaly": is_anomaly,
                "risk_tier": "HIGH",
                "status": "FRAUD",
                "recommended_action": "BLOCK_CARD",
            }
        if is_anomaly:
            return {
                "prediction": 0,
                "is_anomaly": True,
                "risk_tier": "MEDIUM_ZERODAY",
                "status": "SUSPICIOUS_ZERODAY",
                "recommended_action": "SEND_OTP",
            }
        return {
            "prediction": 0,
            "is_anomaly": False,
            "risk_tier": "LOW",
            "status": "LEGIT",
            "recommended_action": "ALLOW",
        }