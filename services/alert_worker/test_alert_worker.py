from collections import OrderedDict
import json
import os
import tempfile
from types import SimpleNamespace

from kafka.errors import CommitFailedError, KafkaTimeoutError
from kafka.structs import OffsetAndMetadata, TopicPartition

from app import ALLOWED_FIELDS, mark_seen, parse_alert, process_once, send_alerts, update_ready_state
from notifier import AlertNotifier

# 1. Strips V1..V28 and arbitrary extra fields, keeping exact 11 ALLOWED_FIELDS (legacy rf_v2 maps risk_level -> risk_tier)
dirty = json.dumps(
    {
        "transaction_id": "TX-1",
        "run_id": "demo-1",
        "amount": 125.5,
        "fraud_score": 0.91,
        "risk_level": "HIGH",
        "model_version": "rf_v2",
        "event_timestamp": 1700000000.0,
        "V1": -1.23,
        "V14": -4.56,
        "V28": 0.78,
        "extra_secret": "leak",
    }
).encode("utf-8")
parsed = parse_alert(dirty)
assert parsed is not None
assert len(ALLOWED_FIELDS) == 11
assert tuple(parsed.keys()) == ALLOWED_FIELDS
assert "risk_level" not in parsed
assert not any(k.startswith("V") for k in parsed)
assert parsed["risk_tier"] == "HIGH"
assert parsed["degraded_mode"] is False
assert parsed["latency_ms"] is None
assert parsed["anomaly_score"] is None
assert parsed["recommended_action"] is None

# 2. Rejects None, malformed bytes/JSON, non-dict JSON, blank/nested transaction_id, and NaN/Inf/bool
assert parse_alert(None) is None
assert parse_alert(b"\xff\xfe") is None
assert parse_alert(b"{bad json") is None
assert parse_alert(b"[1, 2]") is None
assert parse_alert(json.dumps({"transaction_id": "   ", "amount": 10.0, "fraud_score": 0.9}).encode()) is None
assert parse_alert(json.dumps({"amount": 10.0, "fraud_score": 0.9}).encode()) is None
assert parse_alert(json.dumps({"transaction_id": {"V1": -5}, "amount": 10.0, "fraud_score": 0.9}).encode()) is None
assert parse_alert(json.dumps({"transaction_id": ["TX-1"], "amount": 10.0, "fraud_score": 0.9}).encode()) is None
assert parse_alert(json.dumps({"transaction_id": "TX-2", "amount": True, "fraud_score": 0.9}).encode()) is None
assert parse_alert(b'{"transaction_id": "TX-2", "amount": NaN, "fraud_score": 0.9}') is None
assert parse_alert(b'{"transaction_id": "TX-2", "amount": 10.0, "fraud_score": Infinity}') is None

# 3. Handles missing/non-finite event_timestamp and nested/missing optional metadata safely
partial = parse_alert(b'{"transaction_id": "TX-3", "amount": 42, "fraud_score": 0.65, "event_timestamp": NaN}')
assert partial == {
    "transaction_id": "TX-3",
    "run_id": "unknown",
    "model_version": "unknown",
    "amount": 42.0,
    "fraud_score": 0.65,
    "anomaly_score": None,
    "risk_tier": "MEDIUM",
    "recommended_action": None,
    "degraded_mode": False,
    "latency_ms": None,
    "event_timestamp": None,
}

nested_meta = parse_alert(
    json.dumps(
        {
            "transaction_id": "TX-4",
            "run_id": {"V2": 1},
            "risk_level": ["HIGH"],
            "model_version": {"bad": 1},
            "amount": 10.0,
            "fraud_score": 0.9,
        }
    ).encode()
)
assert nested_meta is not None
assert nested_meta["run_id"] == "unknown" and nested_meta["risk_tier"] == "MEDIUM" and nested_meta["model_version"] == "unknown"

# 4. Supports full 11-field hybrid_v3 & fallback_rules degraded payload, sanitizing invalid types and stripping V1..V28
hybrid_parsed = parse_alert(
    json.dumps(
        {
            "transaction_id": "TX-HYB-1",
            "run_id": "demo-zd",
            "model_version": "hybrid_v3",
            "amount": 350.0,
            "fraud_score": 0.21,
            "anomaly_score": 0.82,
            "risk_level": "LOW",
            "risk_tier": "MEDIUM_ZERODAY",
            "recommended_action": "SEND_OTP",
            "degraded_mode": False,
            "latency_ms": 928.5,
            "event_timestamp": 1700000001.0,
            "V14": -5.1,
            "extra": "x",
        }
    ).encode("utf-8")
)
assert hybrid_parsed is not None
assert tuple(hybrid_parsed.keys()) == ALLOWED_FIELDS
assert hybrid_parsed["anomaly_score"] == 0.82
assert hybrid_parsed["risk_tier"] == "MEDIUM_ZERODAY"
assert hybrid_parsed["recommended_action"] == "SEND_OTP"
assert hybrid_parsed["degraded_mode"] is False
assert hybrid_parsed["latency_ms"] == 928.5
assert "V14" not in hybrid_parsed and "extra" not in hybrid_parsed and "risk_level" not in hybrid_parsed

degraded_parsed = parse_alert(
    json.dumps(
        {
            "transaction_id": "TX-DEG-1",
            "run_id": "chaos-1",
            "model_version": "fallback_rules",
            "amount": 2500.0,
            "fraud_score": 0.85,
            "anomaly_score": None,
            "risk_tier": "HIGH",
            "recommended_action": "SEND_OTP",
            "degraded_mode": True,
            "latency_ms": 14.2,
            "event_timestamp": 1700000002.0,
            "V14": -7.2,
            "extra": "secret",
        }
    ).encode("utf-8")
)
assert degraded_parsed is not None
assert tuple(degraded_parsed.keys()) == ALLOWED_FIELDS
assert degraded_parsed["degraded_mode"] is True
assert degraded_parsed["latency_ms"] == 14.2
assert "V14" not in degraded_parsed and "extra" not in degraded_parsed

for bad_degraded in ("true", 1, {"V1": 1}):
    bad_hybrid_bool = parse_alert(
        json.dumps(
            {
                "transaction_id": "TX-HYB-2",
                "amount": 50.0,
                "fraud_score": 0.3,
                "anomaly_score": True,
                "latency_ms": True,
                "degraded_mode": bad_degraded,
                "risk_tier": {"V1": 1},
                "recommended_action": ["BLOCK_CARD"],
            }
        ).encode("utf-8")
    )
    assert bad_hybrid_bool is not None
    assert bad_hybrid_bool["anomaly_score"] is None
    assert bad_hybrid_bool["latency_ms"] is None
    assert bad_hybrid_bool["degraded_mode"] is False
    assert bad_hybrid_bool["risk_tier"] == "MEDIUM"
    assert bad_hybrid_bool["recommended_action"] is None

bad_hybrid_nan = parse_alert(
    b'{"transaction_id": "TX-HYB-3", "amount": 50.0, "fraud_score": 0.3, "anomaly_score": NaN, "latency_ms": NaN}'
)
assert bad_hybrid_nan is not None
assert bad_hybrid_nan["anomaly_score"] is None and bad_hybrid_nan["latency_ms"] is None

# 5. Dedup distinguishes model_version and evicts oldest beyond max_size while keeping refreshed keys
seen: OrderedDict = OrderedDict()
mark_seen(seen, ("TX-1", "rf_v2"), max_size=2)
mark_seen(seen, ("TX-1", "hybrid_v3"), max_size=2)
assert ("TX-1", "rf_v2") in seen and ("TX-1", "hybrid_v3") in seen
mark_seen(seen, ("TX-1", "rf_v2"), max_size=2)  # refresh ("TX-1", "rf_v2")
mark_seen(seen, ("TX-2", "rf_v2"), max_size=2)  # should evict ("TX-1", "hybrid_v3")
assert list(seen.keys()) == [("TX-1", "rf_v2"), ("TX-2", "rf_v2")]

# 6. OffsetAndMetadata 3-arg signature (kafka-python 2.2+ compat) and batch stub send_alerts
om = OffsetAndMetadata(1, "", -1)
assert om.offset == 1 and om.leader_epoch == -1
assert send_alerts([parsed, hybrid_parsed, degraded_parsed], notifier=AlertNotifier(enabled=False)) is True

# 7. Healthcheck ready file is removed after 3 consecutive send failures and recreated on recovery
with tempfile.TemporaryDirectory() as tmpdir:
    ready_path = os.path.join(tmpdir, "ready")
    with open(ready_path, "w", encoding="utf-8"):
        pass

    failures = update_ready_state(False, 0, ready_file=ready_path)
    assert failures == 1 and os.path.exists(ready_path)
    failures = update_ready_state(False, failures, ready_file=ready_path)
    assert failures == 2 and os.path.exists(ready_path)
    failures = update_ready_state(False, failures, ready_file=ready_path)
    assert failures == 3 and not os.path.exists(ready_path)
    failures = update_ready_state(False, failures, ready_file=ready_path)
    assert failures == 4 and not os.path.exists(ready_path)

    failures = update_ready_state(True, failures, ready_file=ready_path)
    assert failures == 0 and os.path.exists(ready_path)

# 8. Transient KafkaError on poll()/commit() keeps process & seen dedup alive and handles /tmp/ready safely
class _FakeConsumer:
    def __init__(self, poll_actions, commit_actions):
        self._poll_actions = list(poll_actions)
        self._commit_actions = list(commit_actions)
        self.seeks = []

    def poll(self, timeout_ms=1000):
        action = self._poll_actions.pop(0)
        if isinstance(action, Exception):
            raise action
        return action

    def commit(self, offsets=None):
        action = self._commit_actions.pop(0)
        if isinstance(action, Exception):
            raise action

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))


tp = TopicPartition("fraud_alerts", 0)
msg = SimpleNamespace(offset=10, value=dirty)
sleeps: list[int] = []

with tempfile.TemporaryDirectory() as tmpdir:
    ready_path = os.path.join(tmpdir, "ready")
    with open(ready_path, "w", encoding="utf-8"):
        pass

    # 8a. poll() KafkaTimeoutError x3 removes ready_path & backs off; empty poll {} restores it
    fake_poll_err = _FakeConsumer(
        [KafkaTimeoutError("t1"), KafkaTimeoutError("t2"), KafkaTimeoutError("t3"), {}],
        [],
    )
    s_seen: OrderedDict = OrderedDict()
    backoff, failures, send_failed = 1, 0, False
    for expected_backoff in (2, 4, 8):
        backoff, failures, send_failed = process_once(
            fake_poll_err,
            s_seen,
            5000,
            backoff,
            failures,
            send_failed,
            lambda: False,
            ready_file=ready_path,
            sleep_fn=lambda s, _: sleeps.append(s),
        )
        assert backoff == expected_backoff and not send_failed
    assert failures == 3 and not os.path.exists(ready_path) and sleeps == [1, 2, 4]

    backoff, failures, send_failed = process_once(
        fake_poll_err,
        s_seen,
        5000,
        backoff,
        failures,
        send_failed,
        lambda: False,
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert backoff == 1 and failures == 0 and os.path.exists(ready_path)

    # 8b. commit() CommitFailedError keeps seen intact so redelivery does not duplicate send_alerts()
    sent_batches: list[list[dict]] = []
    fake_commit_err = _FakeConsumer(
        [{tp: [msg]}, {tp: [msg]}],
        [CommitFailedError("rebalance"), None],
    )
    s_seen = OrderedDict()
    backoff, failures, send_failed = process_once(
        fake_commit_err,
        s_seen,
        5000,
        1,
        0,
        False,
        lambda: False,
        send_fn=lambda batch: (sent_batches.append(batch), True)[1],
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert len(sent_batches) == 1 and ("TX-1", "rf_v2") in s_seen and failures == 1 and backoff == 2

    backoff, failures, send_failed = process_once(
        fake_commit_err,
        s_seen,
        5000,
        backoff,
        failures,
        send_failed,
        lambda: False,
        send_fn=lambda batch: (sent_batches.append(batch), True)[1],
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert len(sent_batches) == 1 and failures == 0 and backoff == 1 and os.path.exists(ready_path)

    # 8c. send_alerts() failure is NOT cleared by an empty poll()
    fake_send_err = _FakeConsumer([{tp: [msg]}, {tp: [msg]}, {tp: [msg]}, {}], [])
    s_seen = OrderedDict()
    backoff, failures, send_failed = 1, 0, False
    for _ in range(3):
        backoff, failures, send_failed = process_once(
            fake_send_err,
            s_seen,
            5000,
            backoff,
            failures,
            send_failed,
            lambda: False,
            send_fn=lambda _: False,
            ready_file=ready_path,
            sleep_fn=lambda s, _: sleeps.append(s),
        )
    assert failures == 3 and send_failed and not os.path.exists(ready_path) and len(fake_send_err.seeks) == 3

    backoff, failures, send_failed = process_once(
        fake_send_err,
        s_seen,
        5000,
        backoff,
        failures,
        send_failed,
        lambda: False,
        send_fn=lambda _: True,
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert failures == 3 and send_failed and not os.path.exists(ready_path)

print("test_alert_worker.py: ALL PASSED")
