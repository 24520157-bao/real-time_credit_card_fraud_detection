from app import build_match, compute_metrics, is_db_reset_allowed, mongo_client_kwargs


assert mongo_client_kwargs("mongodb://mongodb:27017") == {}
assert "tlsCAFile" in mongo_client_kwargs("mongodb+srv://user:pass@cluster.mongodb.net/")
assert "tlsCAFile" in mongo_client_kwargs("mongodb://host:27017/?tls=true")

assert is_db_reset_allowed(None) is False
assert is_db_reset_allowed("false") is False
assert is_db_reset_allowed("true") is True
assert is_db_reset_allowed(" TRUE ") is True

assert build_match("  ", "Tất cả") == {}
assert build_match(" demo-01 ", "Tất cả") == {"run_id": "demo-01"}
assert build_match("demo-01", "rf_v2") == {"run_id": "demo-01", "model_version": "rf_v2"}

empty = compute_metrics({"total": 0, "tp": 0, "fp": 0, "fn": 0, "tn": 0, "avg_latency": None, "flagged_amount": None})
assert empty == {
    "total": 0,
    "tp": 0,
    "fp": 0,
    "fn": 0,
    "tn": 0,
    "flagged": 0,
    "precision": 0.0,
    "recall": 0.0,
    "avg_latency": 0.0,
    "flagged_amount": 0.0,
}

non_zero = compute_metrics({"total": 100, "tp": 12, "fp": 3, "fn": 3, "tn": 82, "avg_latency": 45.6, "flagged_amount": 1234.5})
assert non_zero["flagged"] == 15
assert non_zero["precision"] == 80.0
assert non_zero["recall"] == 80.0
assert non_zero["avg_latency"] == 45.6
assert non_zero["flagged_amount"] == 1234.5

unlabeled = compute_metrics({"total": 1, "tp": 0, "fp": 0, "fn": 0, "tn": 0, "flagged": 1, "avg_latency": 12.0, "flagged_amount": 250.0})
assert unlabeled["flagged"] == 1
assert unlabeled["precision"] == 0.0
assert unlabeled["recall"] == 0.0
assert unlabeled["flagged_amount"] == 250.0

mixed = compute_metrics({"total": 10, "tp": 2, "fp": 1, "fn": 1, "tn": 4, "flagged": 5, "avg_latency": 20.0, "flagged_amount": 500.0})
assert mixed["flagged"] == 5
assert abs(mixed["precision"] - (2 / 3 * 100.0)) < 1e-9

print("test_dashboard.py: ALL PASSED")
