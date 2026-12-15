import json
import os
from pathlib import Path

from app import build_alert_payload, build_mongo_doc, classify_rf_only, write_heartbeat
from hybrid_scorer import FEATURE_COLS as IF_FEATURES, HybridScorer

EXPECTED_MONGO_KEYS = {
    "transaction_id",
    "run_id",
    "model_version",
    "Time",
    "Amount",
    "actual_class",
    "is_synthetic_zeroday",
    "prediction",
    "fraud_score",
    "anomaly_score",
    "is_anomaly",
    "risk_tier",
    "status",
    "recommended_action",
    "alert_queued",
    "degraded_mode",
    "event_timestamp",
    "processed_at",
    "latency_ms",
}
EXPECTED_ALERT_KEYS = {
    "transaction_id",
    "run_id",
    "model_version",
    "amount",
    "fraud_score",
    "anomaly_score",
    "risk_tier",
    "recommended_action",
    "degraded_mode",
    "latency_ms",
    "event_timestamp",
}


def _resolve_model_file(env_key: str, app_name: str, repo_rel: str) -> str | None:
    env_val = (os.getenv(env_key) or "").strip()
    if env_val and Path(env_val).exists():
        return env_val
    here = Path(__file__).resolve()
    candidates = [here.parent / "models" / app_name, here.parent / app_name]
    if len(here.parents) > 2:
        candidates.insert(0, here.parents[2] / repo_rel)
    for p in candidates:
        if p.exists():
            return str(p)
    return None


class _StubHybridScorer:
    """Fallback scorer when isolation_forest.joblib is not mounted (e.g., consumer-rf-v2 on main)."""

    threshold = 0.3094
    anomaly_threshold = 0.6098

    def classify(self, fraud_score: float, anomaly_score: float) -> dict:
        is_anomaly = float(anomaly_score) >= self.anomaly_threshold
        if float(fraud_score) >= self.threshold:
            return {"prediction": 1, "is_anomaly": is_anomaly, "risk_tier": "HIGH", "status": "FRAUD", "recommended_action": "BLOCK_CARD"}
        if is_anomaly:
            return {"prediction": 0, "is_anomaly": True, "risk_tier": "MEDIUM_ZERODAY", "status": "SUSPICIOUS_ZERODAY", "recommended_action": "SEND_OTP"}
        return {"prediction": 0, "is_anomaly": False, "risk_tier": "LOW", "status": "LEGIT", "recommended_action": "ALLOW"}


# 1. rf_only mode (HIGH & LOW, publish_alerts False vs True)
assert classify_rf_only(0.10, 0.3094)["risk_tier"] == "LOW"
assert classify_rf_only(0.45, 0.3094)["risk_tier"] == "HIGH"

rf_doc = build_mongo_doc(
    {"transaction_id": "TX-RF-1", "run_id": None, "Amount": 120.5, "fraud_score": 0.9, "Class": None, "event_timestamp": None},
    model_version="rf_v2",
    threshold=0.3094,
    processed_at=1000.0,
    publish_alerts=False,
)
assert set(rf_doc.keys()) == EXPECTED_MONGO_KEYS
assert rf_doc["prediction"] == 1 and rf_doc["status"] == "FRAUD" and rf_doc["risk_tier"] == "HIGH"
assert rf_doc["anomaly_score"] is None and rf_doc["is_anomaly"] is False
assert rf_doc["recommended_action"] == "BLOCK_CARD" and rf_doc["alert_queued"] is False
assert rf_doc["actual_class"] is None and rf_doc["latency_ms"] == 0.0 and rf_doc["is_synthetic_zeroday"] is False

# 2. hybrid mode with real HybridScorer when model files exist, else stub fallback
if_path = _resolve_model_file("MODEL_IF_PATH", "isolation_forest.joblib", "models/isolation_forest.joblib")
thr_path = _resolve_model_file("THRESHOLD_PATH", "threshold.json", "models/threshold.json")
scorer = HybridScorer(if_path, thr_path) if (if_path and thr_path) else _StubHybridScorer()
base_features = {c: 0.0 for c in IF_FEATURES}

zd_doc = build_mongo_doc(
    {
        **base_features,
        "transaction_id": "TX-ZD-1",
        "run_id": "demo-zd",
        "Amount": 350.0,
        "fraud_score": 0.12,
        "Class": 1.0,
        "is_synthetic_zeroday": True,
        "event_timestamp": 999.0,
    },
    model_version="hybrid_v3",
    threshold=scorer.threshold,
    processed_at=1000.0,
    anomaly_score=scorer.anomaly_threshold + 0.05,
    hybrid_scorer=scorer,
    publish_alerts=True,
)
assert set(zd_doc.keys()) == EXPECTED_MONGO_KEYS
assert zd_doc["prediction"] == 0 and zd_doc["is_anomaly"] is True
assert zd_doc["risk_tier"] == "MEDIUM_ZERODAY" and zd_doc["status"] == "SUSPICIOUS_ZERODAY"
assert zd_doc["recommended_action"] == "SEND_OTP" and zd_doc["alert_queued"] is True
assert zd_doc["is_synthetic_zeroday"] is True and zd_doc["latency_ms"] == 1000.0

low_doc = build_mongo_doc(
    {**base_features, "transaction_id": "TX-LOW-1", "Amount": 12.0, "fraud_score": 0.05, "Class": 0.0, "event_timestamp": 999.5},
    model_version="hybrid_v3",
    threshold=scorer.threshold,
    processed_at=1000.0,
    anomaly_score=0.2,
    hybrid_scorer=scorer,
    publish_alerts=True,
)
assert low_doc["risk_tier"] == "LOW" and low_doc["status"] == "LEGIT" and low_doc["alert_queued"] is False

# 3. build_alert_payload exact 11 Airlock fields (no V1..V28)
alert = build_alert_payload(zd_doc)
assert set(alert.keys()) == EXPECTED_ALERT_KEYS
assert not any(k.startswith("V") for k in alert)
json.dumps(alert, allow_nan=False)

# 4. Poison NaN / Inf metadata handling
nan_doc = build_mongo_doc(
    {
        "transaction_id": "TX-NAN",
        "run_id": "test",
        "Time": float("inf"),
        "Amount": 50.0,
        "fraud_score": 0.9,
        "Class": float("nan"),
        "is_synthetic_zeroday": "bad",
        "event_timestamp": float("nan"),
    },
    model_version="rf_v2",
    threshold=0.3094,
    processed_at=1000.0,
)
assert nan_doc["actual_class"] is None and nan_doc["Time"] is None
assert nan_doc["is_synthetic_zeroday"] is False
assert nan_doc["latency_ms"] == 0.0 and nan_doc["event_timestamp"] == 1000.0
json.dumps(build_alert_payload(nan_doc), allow_nan=False)

# 5. write_heartbeat upserts exact service_heartbeats schema
class _FakeHbCol:
    def __init__(self):
        self.calls = []

    def update_one(self, filt, update, upsert=False):
        self.calls.append((filt, update, upsert))


hb = _FakeHbCol()
write_heartbeat(hb, "consumer-hybrid-v3", "hybrid_v3", "ALIVE", now=1234.5)
write_heartbeat(hb, "consumer-hybrid-v3", "hybrid_v3", "STOPPED", now=1240.0)
assert hb.calls[0] == (
    {"_id": "consumer-hybrid-v3"},
    {"$set": {"service": "consumer-hybrid-v3", "model_version": "hybrid_v3", "last_seen": 1234.5, "status": "ALIVE"}},
    True,
)
assert hb.calls[1][1]["$set"]["status"] == "STOPPED"

print("test_consumer.py: ALL PASSED")
