from app import build_alert_payload, build_mongo_doc, classify_risk

assert classify_risk(0.10, 0.4698) == (0, "LOW")
assert classify_risk(0.55, 0.4698) == (1, "MEDIUM")
assert classify_risk(0.85, 0.4698) == (1, "HIGH")

doc = build_mongo_doc(
    {"transaction_id": "TX-1", "run_id": None, "Amount": 120.5, "fraud_score": 0.9, "Class": None, "event_timestamp": None},
    model_version="rf_v2",
    threshold=0.4698,
    processed_at=1000.0,
)
assert doc["prediction"] == 1 and doc["status"] == "FRAUD" and doc["actual_class"] is None and doc["latency_ms"] == 0.0

alert = build_alert_payload(doc)
assert set(alert.keys()) == {"transaction_id", "run_id", "amount", "fraud_score", "risk_level", "model_version", "event_timestamp"}
assert not any(k.startswith("V") for k in alert)

print("test_consumer.py: ALL PASSED")
