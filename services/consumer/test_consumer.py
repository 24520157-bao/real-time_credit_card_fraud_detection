import json
import os
from pathlib import Path

from unittest.mock import MagicMock, patch

from kafka.errors import TopicAlreadyExistsError

from app import build_alert_payload, build_mongo_doc, classify_rf_only, ensure_topics, process_rows, write_heartbeat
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

    def score_anomaly_batch(self, rows):
        return [0.85 if float(r.get("Amount", 0.0)) >= 1000.0 else 0.20 for r in rows]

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

# 6. process_rows integrates HybridScorer -> Mongo bulk_write -> 11-field Airlock Kafka alerts
class _FakeCol:
    def __init__(self):
        self.batches = []

    def bulk_write(self, ops, ordered=False):
        self.batches.append((ops, ordered))


class _FakeFuture:
    def __init__(self):
        self.waited = False

    def get(self, timeout=10):
        self.waited = True


class _FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushed = 0
        self.futures = []

    def send(self, topic, value=None):
        self.sent.append((topic, value))
        fut = _FakeFuture()
        self.futures.append(fut)
        return fut

    def flush(self):
        self.flushed += 1


extreme_zd = {c: (0.0 if c in {"V1", "V3", "V4", "V7", "V9", "V10", "V11", "V12", "V14", "V16", "V17"} else 8.0) for c in IF_FEATURES}
extreme_zd["Amount"] = 5000.0
hyb_col, hyb_prod = _FakeCol(), _FakeProducer()
hyb_rows = [
    {**base_features, "transaction_id": "TX-B-HIGH", "run_id": "r1", "Amount": 90.0, "fraud_score": 0.91, "Class": 1.0, "event_timestamp": 999.0},
    {**extreme_zd, "transaction_id": "TX-B-ZD", "run_id": "r1", "fraud_score": 0.05, "Class": 1.0, "is_synthetic_zeroday": True, "event_timestamp": 999.5},
    {**base_features, "transaction_id": "TX-B-LOW", "run_id": "r1", "Amount": 15.0, "fraud_score": 0.02, "Class": 0.0, "event_timestamp": 999.8},
]
hyb_docs = process_rows(
    hyb_rows,
    hyb_col,
    hyb_prod,
    "fraud_alerts",
    "hybrid_v3",
    scorer.threshold,
    hybrid_scorer=scorer,
    publish_alerts=True,
    batch_id=7,
    now=1000.0,
)
assert len(hyb_docs) == 3 and len(hyb_col.batches) == 1 and len(hyb_col.batches[0][0]) == 3
assert [d["risk_tier"] for d in hyb_docs] == ["HIGH", "MEDIUM_ZERODAY", "LOW"]
assert len(hyb_prod.sent) == 2 and hyb_prod.flushed == 1 and all(f.waited for f in hyb_prod.futures)
assert {a["transaction_id"] for _, a in hyb_prod.sent} == {"TX-B-HIGH", "TX-B-ZD"}
assert all(set(a.keys()) == EXPECTED_ALERT_KEYS and not any(k.startswith("V") for k in a) for _, a in hyb_prod.sent)

rf_col = _FakeCol()
rf_docs = process_rows(
    hyb_rows[:2],
    rf_col,
    None,
    "fraud_alerts",
    "rf_v2",
    0.3094,
    hybrid_scorer=None,
    publish_alerts=False,
    batch_id=8,
    now=1000.0,
)
assert len(rf_docs) == 2 and all(d["alert_queued"] is False and d["anomaly_score"] is None for d in rf_docs)
assert process_rows([], rf_col, None, "fraud_alerts", "rf_v2", 0.3094) == []

# 7. ensure_topics creates each topic, ignores TopicAlreadyExistsError, and closes admin
fake_admin = MagicMock()
created_names = []


def _fake_create(topics):
    name = topics[0].name
    created_names.append(name)
    if name == "fraud_alerts":
        raise TopicAlreadyExistsError("exists")


fake_admin.create_topics.side_effect = _fake_create
with patch("kafka.admin.KafkaAdminClient", return_value=fake_admin) as mock_cls:
    ensure_topics("kafka:9092", ["transactions_input", "fraud_alerts", "transactions_input", ""])
assert mock_cls.call_args.kwargs == {"bootstrap_servers": "kafka:9092"}
assert created_names == ["transactions_input", "fraud_alerts"]
assert fake_admin.close.call_count == 1

print("test_consumer.py: ALL PASSED")
