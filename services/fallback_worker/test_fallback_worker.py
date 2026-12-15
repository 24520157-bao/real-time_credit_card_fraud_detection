import json
import os
import tempfile

from kafka.structs import OffsetAndMetadata

from app import (
    ALERT_FIELDS,
    build_alert_payload,
    build_fallback_doc,
    is_primary_healthy,
    parse_transaction,
    score_fallback_rules,
    update_ready_state,
)


def _base_tx(**overrides) -> dict:
    tx = {
        "transaction_id": "TX-FB-1",
        "run_id": "chaos-1",
        "event_timestamp": 999.5,
        "Time": 100.0,
        "Amount": 25.0,
        "Class": 0,
        **{f"V{i}": 0.1 for i in range(1, 29)},
    }
    tx.update(overrides)
    return tx


# 1. Heartbeat health evaluation (timeout & STOPPED detection)
now = 1000.0
assert is_primary_healthy({"status": "ALIVE", "last_seen": 995.0}, now, 10.0) is True
assert is_primary_healthy({"status": "ALIVE", "last_seen": 990.0}, now, 10.0) is True
assert is_primary_healthy({"status": "ALIVE", "last_seen": 989.9}, now, 10.0) is False
assert is_primary_healthy({"status": "STOPPED", "last_seen": 999.0}, now, 10.0) is False
assert is_primary_healthy(None, now, 10.0) is False
assert is_primary_healthy({"status": "ALIVE", "last_seen": float("nan")}, now, 10.0) is False

# 2. Input transaction parser & poison-pill guard
valid_raw = json.dumps(_base_tx(V14=-4.5, V12=-4.2, Amount=120.0)).encode("utf-8")
parsed = parse_transaction(valid_raw)
assert parsed is not None and parsed["transaction_id"] == "TX-FB-1" and parsed["V14"] == -4.5

assert parse_transaction(None) is None
assert parse_transaction(b"{bad") is None
assert parse_transaction(json.dumps(_base_tx(transaction_id="   ")).encode()) is None
assert parse_transaction(json.dumps(_base_tx(Amount=True)).encode()) is None
assert parse_transaction(valid_raw.replace(b"-4.5", b"NaN")) is None
assert parse_transaction(valid_raw.replace(b"-4.2", b"Infinity")) is None

# 3. Pure Python fallback heuristic rules (never returns BLOCK_CARD)
s_low, p_low, t_low, a_low = score_fallback_rules(_base_tx())
assert (p_low, t_low, a_low) == (0, "LOW", "ALLOW") and s_low < 0.50

s_pca, p_pca, t_pca, a_pca = score_fallback_rules(_base_tx(V14=-4.5, V12=-4.2))
assert (p_pca, t_pca, a_pca) == (1, "HIGH", "SEND_OTP") and s_pca >= 0.50

s_amt, p_amt, t_amt, a_amt = score_fallback_rules(_base_tx(Amount=2500.0, V14=-3.0))
assert (p_amt, t_amt, a_amt) == (1, "HIGH", "SEND_OTP") and s_amt >= 0.50

s_zd, p_zd, t_zd, a_zd = score_fallback_rules(_base_tx(V3=6.1, V7=-5.4, V21=5.2))
assert (p_zd, t_zd, a_zd) == (1, "HIGH", "SEND_OTP") and s_zd >= 0.50

# 4. Contract 4.1 Mongo doc (19 fields) & Contract 4.3 Alert payload (11 fields, ZERO V1..V28)
doc = build_fallback_doc(_base_tx(V14=-5.0, V17=-4.5, Amount=2200.0, Class=1), processed_at=1000.0)
assert len(doc) == 19
assert doc["model_version"] == "fallback_rules"
assert doc["degraded_mode"] is True
assert doc["anomaly_score"] is None and doc["is_anomaly"] is None
assert doc["recommended_action"] == "SEND_OTP"
assert doc["alert_queued"] is True
assert doc["latency_ms"] == 500.0

alert = build_alert_payload(doc)
assert len(ALERT_FIELDS) == 11
assert tuple(alert.keys()) == ALERT_FIELDS
assert alert["degraded_mode"] is True
assert alert["recommended_action"] == "SEND_OTP"
assert not any(k.startswith("V") for k in alert)
json.dumps(alert, allow_nan=False)

# 5. OffsetAndMetadata 3-arg compat & /tmp/ready state transitions
om = OffsetAndMetadata(5, "", -1)
assert om.offset == 5 and om.leader_epoch == -1

with tempfile.TemporaryDirectory() as tmpdir:
    ready_path = os.path.join(tmpdir, "ready")
    with open(ready_path, "w", encoding="utf-8"):
        pass
    f = update_ready_state(False, 0, ready_file=ready_path)
    assert f == 1 and os.path.exists(ready_path)
    f = update_ready_state(False, f, ready_file=ready_path)
    assert f == 2 and os.path.exists(ready_path)
    f = update_ready_state(False, f, ready_file=ready_path)
    assert f == 3 and not os.path.exists(ready_path)
    f = update_ready_state(True, f, ready_file=ready_path)
    assert f == 0 and os.path.exists(ready_path)

print("test_fallback_worker.py: ALL PASSED")
