import json
import os
import tempfile

from app import (
    DEFAULT_IF_THRESHOLD,
    DEFAULT_RF_THRESHOLD,
    build_kpi_pipeline,
    build_match,
    build_recent_pipeline,
    build_shadow_twin_pipeline,
    compute_metrics,
    evaluate_system_status,
    format_action_label,
    is_db_reset_allowed,
    load_thresholds,
    merge_model_options,
    mongo_client_kwargs,
    normalize_action,
    normalize_risk_tier,
    prepare_display_df,
)
from seed_mock_mongo import build_mock_docs

# 1. Mongo URI & DB reset safety helpers
assert mongo_client_kwargs("mongodb://mongodb:27017") == {}
assert "tlsCAFile" in mongo_client_kwargs("mongodb+srv://user:pass@cluster.mongodb.net/")
assert "tlsCAFile" in mongo_client_kwargs("mongodb://host:27017/?tls=true")

assert is_db_reset_allowed(None) is False
assert is_db_reset_allowed("false") is False
assert is_db_reset_allowed("true") is True
assert is_db_reset_allowed(" TRUE ") is True

# 2. Threshold loading with fallback aligned to models/threshold.json
assert DEFAULT_RF_THRESHOLD == 0.3094 and DEFAULT_IF_THRESHOLD == 0.6098
with tempfile.TemporaryDirectory() as tmpdir:
    rf_only_path = os.path.join(tmpdir, "th_rf.json")
    with open(rf_only_path, "w", encoding="utf-8") as f:
        json.dump({"threshold": 0.31}, f)
    assert load_thresholds(rf_only_path) == (0.31, DEFAULT_IF_THRESHOLD, True)

    both_path = os.path.join(tmpdir, "th_both.json")
    with open(both_path, "w", encoding="utf-8") as f:
        json.dump({"threshold": 0.47, "anomaly_threshold": 0.68}, f)
    assert load_thresholds(both_path) == (0.47, 0.68, False)

    assert load_thresholds(os.path.join(tmpdir, "missing.json")) == (
        DEFAULT_RF_THRESHOLD,
        DEFAULT_IF_THRESHOLD,
        True,
    )

# 3. Match & Aggregation pipeline builders (Shadow Twin dedup; KPI never filtered by risk_tier)
assert build_match("  ", "Tất cả") == {}
assert build_match(" demo-01 ", "Tất cả") == {"run_id": "demo-01"}
assert build_match("demo-01", "rf_v2") == {"run_id": "demo-01", "model_version": "rf_v2"}

all_pipe = build_kpi_pipeline("demo-01", "Tất cả")
assert not any("$sort" in st for st in all_pipe)
assert not any("$match" in st and "_tier" in st["$match"] for st in all_pipe)
dedup_stages = [st for st in all_pipe if "$group" in st and st["$group"].get("_id") == "$transaction_id"]
assert len(dedup_stages) == 1 and "$top" in dedup_stages[0]["$group"]["doc"]
assert set(dedup_stages[0]["$group"]["doc"]["$top"]["output"].keys()) == {
    "_tier",
    "actual_class",
    "latency_ms",
    "Amount",
}
single_pipe = build_kpi_pipeline("demo-01", "hybrid_v3")
assert not any("$group" in st and st["$group"].get("_id") == "$transaction_id" for st in single_pipe)

# 3b. build_recent_pipeline deduplicates Shadow Twin BEFORE filtering _tier
recent_all_low = build_recent_pipeline("demo-01", "Tất cả", "LOW", limit=50)
dedup_idx = next(i for i, st in enumerate(recent_all_low) if "$group" in st and st["$group"].get("_id") == "$transaction_id")
tier_match_idx = next(i for i, st in enumerate(recent_all_low) if st == {"$match": {"_tier": "LOW"}})
assert dedup_idx < tier_match_idx
assert recent_all_low[dedup_idx]["$group"]["doc"]["$top"]["output"] == "$$ROOT"
assert {"$sort": {"processed_at": -1}} in recent_all_low
assert {"$limit": 50} in recent_all_low

recent_single = build_recent_pipeline("demo-01", "hybrid_v3", "Tất cả", limit=200)
assert not any("$group" in st for st in recent_single)
assert not any("$match" in st and "_tier" in st["$match"] for st in recent_single)

st_pipe = build_shadow_twin_pipeline("demo-01")
assert st_pipe[0]["$match"] == {"model_version": {"$in": ["rf_v2", "hybrid_v3"]}, "run_id": "demo-01"}

# 4. compute_metrics (legacy + MEDIUM_ZERODAY + $percentile list unpacking)
empty = compute_metrics(
    {"total": 0, "tp": 0, "fp": 0, "fn": 0, "tn": 0, "avg_latency": None, "flagged_amount": None}
)
assert empty == {
    "total": 0,
    "tp": 0,
    "fp": 0,
    "fn": 0,
    "tn": 0,
    "high_count": 0,
    "zeroday_count": 0,
    "flagged": 0,
    "precision": 0.0,
    "recall": 0.0,
    "avg_latency": 0.0,
    "p95_latency": 0.0,
    "flagged_amount": 0.0,
}

zd_metrics = compute_metrics(
    {
        "total": 120,
        "high_count": 15,
        "zeroday_count": 10,
        "flagged": 25,
        "tp": 23,
        "fp": 2,
        "fn": 2,
        "tn": 93,
        "avg_latency": 312.5,
        "p95_latency": [488.2],
        "risky_amount": 18500.0,
    }
)
assert zd_metrics["high_count"] == 15
assert zd_metrics["zeroday_count"] == 10
assert zd_metrics["flagged"] == 25
assert zd_metrics["p95_latency"] == 488.2
assert zd_metrics["flagged_amount"] == 18500.0
assert abs(zd_metrics["precision"] - (23 / 25 * 100.0)) < 1e-9
assert abs(zd_metrics["recall"] - (23 / 25 * 100.0)) < 1e-9
assert compute_metrics({"p95_latency": [None]})["p95_latency"] == 0.0

unlabeled = compute_metrics(
    {"total": 1, "tp": 0, "fp": 0, "fn": 0, "tn": 0, "flagged": 1, "avg_latency": 12.0, "flagged_amount": 250.0}
)
assert unlabeled["flagged"] == 1
assert unlabeled["precision"] == 0.0
assert unlabeled["recall"] == 0.0
assert unlabeled["flagged_amount"] == 250.0

mixed = compute_metrics(
    {"total": 10, "tp": 2, "fp": 1, "fn": 1, "tn": 4, "flagged": 5, "avg_latency": 20.0, "flagged_amount": 500.0}
)
assert mixed["flagged"] == 5
assert abs(mixed["precision"] - (2 / 3 * 100.0)) < 1e-9

# 5. Legacy doc backward compatibility
legacy_fraud = {"transaction_id": "TX-OLD-1", "status": "FRAUD", "prediction": 1, "Amount": 200.0}
legacy_legit = {"transaction_id": "TX-OLD-2", "status": "LEGIT", "prediction": 0, "Amount": 20.0}
zd_doc = {"transaction_id": "TX-ZD-1", "risk_tier": "MEDIUM_ZERODAY", "prediction": 0, "degraded_mode": False}
assert normalize_risk_tier(legacy_fraud) == "HIGH"
assert normalize_action(legacy_fraud) == "BLOCK_CARD"
assert normalize_risk_tier(legacy_legit) == "LOW"
assert normalize_action(legacy_legit) == "ALLOW"
assert normalize_risk_tier(zd_doc) == "MEDIUM_ZERODAY"
assert normalize_action(zd_doc) == "SEND_OTP"
assert format_action_label("BLOCK_CARD") == "🔒 Khóa thẻ"
assert format_action_label("SEND_OTP") == "📲 Gửi OTP"

df = prepare_display_df([legacy_fraud, legacy_legit, zd_doc])
assert list(df["risk_tier"]) == ["HIGH", "LOW", "MEDIUM_ZERODAY"]
assert list(df["action_label"]) == ["🔒 Khóa thẻ", "✅ Cho phép", "📲 Gửi OTP"]
assert list(df["airlock_status"]) == ["—", "—", "—"]
assert list(df["mode_label"]) == ["NORMAL", "NORMAL", "NORMAL"]

# 6. DEGRADED_MODE heartbeat evaluation
now = 1000.0
assert evaluate_system_status(
    {"status": "ALIVE", "last_seen": 997.0},
    {"mode": "STANDBY", "degraded_mode": False, "last_seen": 998.0},
    now,
    10.0,
)["is_degraded"] is False
assert evaluate_system_status(
    {"status": "ALIVE", "last_seen": 997.0},
    {"mode": "DEGRADED_MODE", "degraded_mode": True, "last_seen": 998.0},
    now,
    10.0,
)["is_degraded"] is True
assert evaluate_system_status(
    {"status": "ALIVE", "last_seen": 985.0},
    {"mode": "STANDBY", "degraded_mode": False, "last_seen": 998.0},
    now,
    10.0,
)["is_degraded"] is True
assert evaluate_system_status(
    {"status": "ALIVE", "last_seen": 997.0},
    {"mode": "DEGRADED_MODE", "degraded_mode": True, "last_seen": 985.0},
    now,
    10.0,
)["is_degraded"] is False
assert evaluate_system_status(
    {"status": "ALIVE", "last_seen": 997.0},
    {"mode": "DEGRADED_MODE", "degraded_mode": True},
    now,
    10.0,
)["is_degraded"] is False
assert evaluate_system_status(
    {"status": "ALIVE", "last_seen": 997.0},
    {"mode": "DEGRADED_MODE", "degraded_mode": True, "last_seen": float("nan")},
    now,
    10.0,
)["is_degraded"] is False
assert evaluate_system_status(
    {"status": "STOPPED", "last_seen": 999.0},
    {"mode": "DEGRADED_MODE", "degraded_mode": True, "last_seen": 985.0},
    now,
    10.0,
)["is_degraded"] is True
assert evaluate_system_status(
    {"status": "STOPPED", "last_seen": 999.0}, None, now, 10.0
)["is_degraded"] is True
assert evaluate_system_status(None, None, now, 10.0)["is_degraded"] is False

# 7. Dynamic model options merge
assert merge_model_options(["rf_v2", "custom_v4"]) == [
    "Tất cả", "hybrid_v3", "rf_v2", "fallback_rules", "custom_v4"
]

# 8. seed_mock_mongo deterministic Shadow Twin + Zero-day + --degraded payload
tx_normal, hb_normal = build_mock_docs("mock-ui-test", 1000.0, degraded=False)
hyb = [d for d in tx_normal if d["model_version"] == "hybrid_v3"]
rf = [d for d in tx_normal if d["model_version"] == "rf_v2"]
assert len(hyb) == 120 and len(rf) == 120
assert {d["transaction_id"] for d in hyb} == {d["transaction_id"] for d in rf}
hyb_zd = [d for d in hyb if d["risk_tier"] == "MEDIUM_ZERODAY"]
assert len(hyb_zd) == 10
assert all(
    d["prediction"] == 0
    and d["status"] == "SUSPICIOUS_ZERODAY"
    and d["is_synthetic_zeroday"] is True
    and 0.05 <= d["fraud_score"] <= 0.25
    and 0.65 <= d["anomaly_score"] <= 0.85
    for d in hyb_zd
)
assert all(d["status"] == "FRAUD" for d in hyb if d["risk_tier"] == "HIGH")
assert all(d["status"] == "LEGIT" for d in hyb if d["risk_tier"] == "LOW")
assert len([d for d in rf if d["risk_tier"] == "MEDIUM_ZERODAY"]) == 0
assert any(h["_id"] == "consumer-hybrid-v3" and h["status"] == "ALIVE" for h in hb_normal)

tx_deg, hb_deg = build_mock_docs("mock-ui-test", 1000.0, degraded=True)
fb = [d for d in tx_deg if d["model_version"] == "fallback_rules"]
assert len(fb) == 10 and all(d["degraded_mode"] is True for d in fb)
assert any(h["_id"] == "fallback-rule-worker" and h["degraded_mode"] is True for h in hb_deg)

print("test_dashboard.py: ALL PASSED")
