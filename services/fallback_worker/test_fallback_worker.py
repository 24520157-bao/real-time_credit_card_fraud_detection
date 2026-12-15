import json
import os
import tempfile
from types import SimpleNamespace

from kafka.errors import CommitFailedError, KafkaTimeoutError
from kafka.structs import OffsetAndMetadata, TopicPartition

from app import (
    ALERT_FIELDS,
    build_alert_payload,
    build_fallback_doc,
    is_primary_healthy,
    parse_transaction,
    poll_and_process_once,
    score_fallback_rules,
    sync_heartbeat_if_due,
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
assert is_primary_healthy(None, 1030.0, 10.0, started_at=1000.0) is True
assert is_primary_healthy(None, 1045.0, 10.0, started_at=1000.0) is True
assert is_primary_healthy(None, 1045.1, 10.0, started_at=1000.0) is False
assert is_primary_healthy(None, 1055.0, 60.0, started_at=1000.0) is True
assert is_primary_healthy({"status": "STOPPED", "last_seen": 990.0}, 1030.0, 10.0, started_at=1000.0) is True
assert is_primary_healthy({"status": "STOPPED", "last_seen": 990.0}, 1046.0, 10.0, started_at=1000.0) is False
assert is_primary_healthy({"status": "ALIVE", "last_seen": 990.0}, 1030.0, 10.0, started_at=1000.0) is True
assert is_primary_healthy({"status": "ALIVE", "last_seen": 990.0}, 1046.0, 10.0, started_at=1000.0) is False
assert is_primary_healthy({"status": "STOPPED", "last_seen": 1005.0}, 1005.0, 10.0, started_at=1000.0) is False
assert is_primary_healthy({"status": "ALIVE", "last_seen": float("nan")}, now, 10.0) is False

# 2. Input transaction parser & poison-pill guard
valid_raw = json.dumps(_base_tx(V14=-4.5, V12=-4.2, Amount=120.0)).encode("utf-8")
parsed = parse_transaction(valid_raw)
assert parsed is not None and parsed["transaction_id"] == "TX-FB-1" and parsed["V14"] == -4.5
assert parsed["is_synthetic_zeroday"] is False

zd_raw = json.dumps(_base_tx(is_synthetic_zeroday=True)).encode("utf-8")
assert parse_transaction(zd_raw)["is_synthetic_zeroday"] is True
for bad_zd in ("true", 1, None):
    assert parse_transaction(json.dumps(_base_tx(is_synthetic_zeroday=bad_zd)).encode("utf-8"))["is_synthetic_zeroday"] is False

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
assert doc["is_synthetic_zeroday"] is False
assert doc["model_version"] == "fallback_rules"
assert doc["degraded_mode"] is True
assert doc["anomaly_score"] is None and doc["is_anomaly"] is None
assert doc["recommended_action"] == "SEND_OTP"
assert doc["alert_queued"] is True
assert doc["latency_ms"] == 500.0

doc_zd = build_fallback_doc(_base_tx(is_synthetic_zeroday=True), processed_at=1000.0)
assert doc_zd["is_synthetic_zeroday"] is True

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

# 6. Kafka error handling in STANDBY & DEGRADED_MODE
class _FakeConsumer:
    def __init__(self, poll_actions, commit_actions, seek_error=None):
        self._poll_actions = list(poll_actions)
        self._commit_actions = list(commit_actions)
        self._seek_error = seek_error
        self.seeks = []
        self.commits = []

    def poll(self, timeout_ms=1000):
        action = self._poll_actions.pop(0)
        if isinstance(action, Exception):
            raise action
        return action

    def commit(self, offsets=None):
        action = self._commit_actions.pop(0)
        if isinstance(action, Exception):
            raise action
        self.commits.append(offsets)

    def seek(self, tp, offset):
        if self._seek_error is not None:
            raise self._seek_error
        self.seeks.append((tp, offset))


class _FakeFuture:
    def get(self, timeout=10):
        return None


class _FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, value=None):
        self.sent.append((topic, value))
        return _FakeFuture()

    def flush(self):
        pass


class _FakeTxCol:
    def __init__(self):
        self.batches = []

    def bulk_write(self, ops, ordered=False):
        self.batches.append(ops)


tp = TopicPartition("transactions_input", 0)
msg_degraded = SimpleNamespace(
    offset=42,
    value=json.dumps(_base_tx(V14=-4.5, V12=-4.2, Amount=120.0)).encode("utf-8"),
)

with tempfile.TemporaryDirectory() as tmpdir:
    ready_path = os.path.join(tmpdir, "ready")
    with open(ready_path, "w", encoding="utf-8"):
        pass

    # 6a. STANDBY poll() KafkaTimeoutError x3 removes ready_path & backs off; empty {} restores it
    sleeps = []
    fake_poll_err = _FakeConsumer(
        [KafkaTimeoutError("t1"), KafkaTimeoutError("t2"), KafkaTimeoutError("t3"), {}],
        [],
    )
    backoff, failures = 1, 0
    for expected_backoff in (2, 4, 8):
        backoff, failures = poll_and_process_once(
            fake_poll_err,
            _FakeProducer(),
            _FakeTxCol(),
            "fraud_alerts",
            "fallback_rules",
            False,
            backoff,
            failures,
            lambda: False,
            ready_file=ready_path,
            sleep_fn=lambda s, _: sleeps.append(s),
        )
        assert backoff == expected_backoff
    assert failures == 3 and not os.path.exists(ready_path) and sleeps == [1, 2, 4]

    backoff, failures = poll_and_process_once(
        fake_poll_err,
        _FakeProducer(),
        _FakeTxCol(),
        "fraud_alerts",
        "fallback_rules",
        False,
        backoff,
        failures,
        lambda: False,
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert backoff == 1 and failures == 0 and os.path.exists(ready_path)

    # 6b. STANDBY commit() CommitFailedError + failing seek() does not crash; next commit recovers
    fake_commit_err = _FakeConsumer(
        [{tp: [msg_degraded]}, {tp: [msg_degraded]}],
        [CommitFailedError("rebalance"), None],
        seek_error=KafkaTimeoutError("unassigned"),
    )
    backoff, failures = poll_and_process_once(
        fake_commit_err,
        _FakeProducer(),
        _FakeTxCol(),
        "fraud_alerts",
        "fallback_rules",
        False,
        1,
        0,
        lambda: False,
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert backoff == 2 and failures == 1

    backoff, failures = poll_and_process_once(
        fake_commit_err,
        _FakeProducer(),
        _FakeTxCol(),
        "fraud_alerts",
        "fallback_rules",
        False,
        backoff,
        failures,
        lambda: False,
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert backoff == 1 and failures == 0 and len(fake_commit_err.commits) == 1

    # 6c. DEGRADED_MODE commit() CommitFailedError rewinds offset & backs off without crashing
    fake_deg_consumer = _FakeConsumer(
        [{tp: [msg_degraded]}],
        [CommitFailedError("rebalance")],
    )
    fake_producer = _FakeProducer()
    fake_tx_col = _FakeTxCol()
    backoff, failures = poll_and_process_once(
        fake_deg_consumer,
        fake_producer,
        fake_tx_col,
        "fraud_alerts",
        "fallback_rules",
        True,
        1,
        0,
        lambda: False,
        ready_file=ready_path,
        sleep_fn=lambda s, _: sleeps.append(s),
    )
    assert backoff == 2 and failures == 1
    assert len(fake_tx_col.batches) == 1 and len(fake_producer.sent) == 1
    assert fake_deg_consumer.seeks == [(tp, 42)]

# 7. Heartbeat polling throttle & startup grace transition
class _FakeHbCol:
    def __init__(self, doc=None):
        self.doc = doc
        self.find_calls = 0
        self.update_calls = 0

    def find_one(self, query):
        self.find_calls += 1
        return self.doc

    def update_one(self, filt, update, upsert=False):
        self.update_calls += 1


fake_hb = _FakeHbCol(doc=None)
degraded, last_check = sync_heartbeat_if_due(
    fake_hb, "consumer-hybrid-v3", "fallback-rule-worker", None, 0.0, 1000.0, 10.0, 2.0, 1000.0
)
assert degraded is False and last_check == 1000.0
assert fake_hb.find_calls == 1 and fake_hb.update_calls == 1

degraded, last_check = sync_heartbeat_if_due(
    fake_hb, "consumer-hybrid-v3", "fallback-rule-worker", degraded, last_check, 1000.5, 10.0, 2.0, 1000.0
)
assert degraded is False and last_check == 1000.0
assert fake_hb.find_calls == 1 and fake_hb.update_calls == 1

degraded, last_check = sync_heartbeat_if_due(
    fake_hb, "consumer-hybrid-v3", "fallback-rule-worker", degraded, last_check, 1002.1, 10.0, 2.0, 1000.0
)
assert degraded is False and last_check == 1002.1
assert fake_hb.find_calls == 2 and fake_hb.update_calls == 2

degraded, last_check = sync_heartbeat_if_due(
    fake_hb, "consumer-hybrid-v3", "fallback-rule-worker", degraded, last_check, 1050.0, 10.0, 2.0, 1000.0
)
assert degraded is True and last_check == 1050.0
assert fake_hb.find_calls == 3 and fake_hb.update_calls == 3

print("test_fallback_worker.py: ALL PASSED")
