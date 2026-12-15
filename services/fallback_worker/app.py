import json
import math
import os
import signal
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata
from pymongo import MongoClient, UpdateOne

FEATURE_COLS = ("Amount",) + tuple(f"V{i}" for i in range(1, 29))
ALERT_FIELDS = (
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
)
READY_FILE = "/tmp/ready"


def _finite_num(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _safe_str(val) -> str | None:
    if isinstance(val, bool) or not isinstance(val, (str, int)):
        return None
    s = str(val).strip()
    return s or None


def update_ready_state(
    ok: bool,
    consecutive_failures: int,
    ready_file: str = READY_FILE,
    max_failures: int = 3,
) -> int:
    if ok:
        if not os.path.exists(ready_file):
            with open(ready_file, "w", encoding="utf-8"):
                pass
        return 0
    failures = consecutive_failures + 1
    if failures >= max_failures:
        try:
            os.remove(ready_file)
        except FileNotFoundError:
            pass
    return failures


def is_primary_healthy(
    hb_doc: dict | None,
    now: float,
    timeout_sec: float,
    started_at: float | None = None,
) -> bool:
    # TODO(TEAM-TV2): Đảm bảo consumer-hybrid-v3 ghi heartbeat _id="consumer-hybrid-v3" (status="ALIVE", last_seen=time.time()) mỗi 3s vào service_heartbeats để Circuit Breaker tự hạ về STANDBY.
    if hb_doc is None:
        return started_at is not None and (now - started_at) <= max(timeout_sec, 20.0)
    if not isinstance(hb_doc, dict) or hb_doc.get("status") != "ALIVE":
        return False
    last_seen = _finite_num(hb_doc.get("last_seen"))
    if last_seen is None:
        return False
    return (now - last_seen) <= timeout_sec


def parse_transaction(raw: bytes | None) -> dict | None:
    if raw is None:
        return None
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    tx_id = _safe_str(data.get("transaction_id"))
    if tx_id is None:
        return None

    parsed = {
        "transaction_id": tx_id,
        "run_id": _safe_str(data.get("run_id")) or "unknown",
        "event_timestamp": _finite_num(data.get("event_timestamp")),
        "Time": _finite_num(data.get("Time")),
        "Class": _finite_num(data.get("Class")),
        "is_synthetic_zeroday": data.get("is_synthetic_zeroday") is True,
    }
    for col in FEATURE_COLS:
        val = _finite_num(data.get(col))
        if val is None:
            return None
        parsed[col] = val
    return parsed


def score_fallback_rules(tx: dict) -> tuple[float, int, str, str]:
    # TODO(TEAM-TV1): Có thể hiệu chỉnh lại ngưỡng heuristic (Amount, |V14|, |V17|, |V12|, outlier count) theo tập dữ liệu thực tế nếu cần.
    score = 0.05
    v14 = abs(tx["V14"])
    v17 = abs(tx["V17"])
    v12 = abs(tx["V12"])
    amount = tx["Amount"]

    if v14 >= 4.0:
        score += 0.35
    elif v14 >= 2.5:
        score += 0.15

    if v17 >= 4.0:
        score += 0.30
    elif v17 >= 2.5:
        score += 0.15

    if v12 >= 4.0:
        score += 0.25
    elif v12 >= 2.5:
        score += 0.10

    if amount >= 2000.0:
        score += 0.30
    elif amount >= 1000.0:
        score += 0.10

    outlier_dims = sum(1 for i in range(1, 29) if abs(tx[f"V{i}"]) >= 5.0)
    if outlier_dims >= 3:
        score += 0.45
    elif outlier_dims >= 2:
        score += 0.20

    score = round(min(0.99, score), 4)
    if score >= 0.50:
        return score, 1, "HIGH", "SEND_OTP"
    return score, 0, "LOW", "ALLOW"


def build_fallback_doc(tx: dict, processed_at: float, model_version: str = "fallback_rules") -> dict:
    fraud_score, pred, risk_tier, action = score_fallback_rules(tx)
    ev_ts = tx.get("event_timestamp")
    latency_ms = round((processed_at - ev_ts) * 1000, 2) if ev_ts is not None else 0.0
    raw_class = tx.get("Class")
    return {
        "transaction_id": tx["transaction_id"],
        "run_id": tx.get("run_id") or "unknown",
        "model_version": model_version,
        "Time": tx.get("Time"),
        "Amount": float(tx["Amount"]),
        "actual_class": int(raw_class) if raw_class is not None else None,
        "is_synthetic_zeroday": tx.get("is_synthetic_zeroday") is True,
        "prediction": pred,
        "fraud_score": fraud_score,
        "anomaly_score": None,
        "is_anomaly": None,
        "risk_tier": risk_tier,
        "status": "FRAUD" if pred == 1 else "LEGIT",
        "recommended_action": action,
        "alert_queued": pred == 1,
        "degraded_mode": True,
        "event_timestamp": ev_ts if ev_ts is not None else processed_at,
        "processed_at": processed_at,
        "latency_ms": latency_ms,
    }


def build_alert_payload(doc: dict) -> dict:
    # TODO(TEAM-TV2): Khi alert-worker gắn notifier.py, các bản tin degraded_mode=True từ đây sẽ tự hiện cảnh báo [DEGRADED_MODE] lên Telegram/Discord.
    return {
        "transaction_id": doc["transaction_id"],
        "run_id": doc["run_id"],
        "model_version": doc["model_version"],
        "amount": doc["Amount"],
        "fraud_score": doc["fraud_score"],
        "anomaly_score": None,
        "risk_tier": doc["risk_tier"],
        "recommended_action": doc["recommended_action"],
        "degraded_mode": True,
        "latency_ms": doc["latency_ms"],
        "event_timestamp": doc["event_timestamp"],
    }


def _write_heartbeat(hb_col, service_name: str, watched_service: str, degraded: bool, now: float) -> None:
    hb_col.update_one(
        {"_id": service_name},
        {
            "$set": {
                "service": service_name,
                "mode": "DEGRADED_MODE" if degraded else "STANDBY",
                "degraded_mode": degraded,
                "last_seen": now,
                "watched_service": watched_service,
            }
        },
        upsert=True,
    )


def sync_heartbeat_if_due(
    hb_col,
    watched_service: str,
    service_name: str,
    prev_degraded: bool | None,
    last_hb_check: float,
    now: float,
    timeout_sec: float,
    poll_interval: float,
    started_at: float,
) -> tuple[bool, float]:
    if prev_degraded is not None and (now - last_hb_check) < poll_interval:
        return prev_degraded, last_hb_check

    hb_doc = hb_col.find_one({"_id": watched_service})
    degraded = not is_primary_healthy(hb_doc, now, timeout_sec, started_at=started_at)
    _write_heartbeat(hb_col, service_name, watched_service, degraded, now)
    if prev_degraded is not None and degraded != prev_degraded:
        transition = "STANDBY -> DEGRADED_MODE" if degraded else "DEGRADED_MODE -> STANDBY"
        print(f"[fallback-worker] Circuit Breaker {transition}", flush=True)
    elif prev_degraded is None:
        init_mode = "DEGRADED_MODE" if degraded else "STANDBY"
        print(f"[fallback-worker] Initial mode={init_mode}", flush=True)
    return degraded, now


def _sleep_with_stop(seconds: int, is_stopping) -> None:
    for _ in range(seconds):
        if is_stopping():
            break
        time.sleep(1)


def poll_and_process_once(
    consumer,
    producer,
    tx_col,
    alert_topic: str,
    model_version: str,
    degraded: bool,
    backoff: int,
    consecutive_failures: int,
    is_stopping,
    ready_file: str = READY_FILE,
    sleep_fn=_sleep_with_stop,
) -> tuple[int, int]:
    first_offsets: dict = {}
    last_offsets: dict = {}
    parsed_txs: list[dict] = []

    try:
        records = consumer.poll(timeout_ms=1000)
        if not records:
            consecutive_failures = update_ready_state(True, consecutive_failures, ready_file=ready_file)
            return 1, consecutive_failures

        for tp, msgs in records.items():
            for msg in msgs:
                if is_stopping():
                    try:
                        consumer.seek(tp, msg.offset)
                    except Exception:
                        pass
                    break
                first_offsets.setdefault(tp, msg.offset)
                last_offsets[tp] = msg.offset
                if not degraded:
                    continue
                tx = parse_transaction(msg.value)
                if tx is None:
                    print(
                        f"[fallback-worker][WARN] Skipping invalid message partition={tp.partition} offset={msg.offset}",
                        flush=True,
                    )
                    continue
                parsed_txs.append(tx)

        if degraded and parsed_txs:
            processed_at = time.time()
            docs = [build_fallback_doc(tx, processed_at, model_version) for tx in parsed_txs]
            ops = [
                UpdateOne(
                    {"transaction_id": d["transaction_id"], "model_version": d["model_version"]},
                    {"$set": d},
                    upsert=True,
                )
                for d in docs
            ]
            tx_col.bulk_write(ops, ordered=False)
            alerts = [build_alert_payload(d) for d in docs if d["prediction"] == 1]
            futures = [producer.send(alert_topic, value=a) for a in alerts]
            if futures:
                producer.flush()
                for fut in futures:
                    fut.get(timeout=10)
            print(
                f"[fallback-worker][DEGRADED_MODE] {len(docs)} tx | {len(alerts)} SEND_OTP",
                flush=True,
            )

        if last_offsets:
            consumer.commit(
                offsets={tp: OffsetAndMetadata(off + 1, "", -1) for tp, off in last_offsets.items()}
            )
        consecutive_failures = update_ready_state(True, consecutive_failures, ready_file=ready_file)
        return 1, consecutive_failures
    except Exception as exc:
        mode_name = "DEGRADED_MODE" if degraded else "STANDBY"
        print(f"[fallback-worker][ERROR] {mode_name} processing failed ({type(exc).__name__})", flush=True)
        consecutive_failures = update_ready_state(False, consecutive_failures, ready_file=ready_file)
        for tp, off in first_offsets.items():
            try:
                consumer.seek(tp, off)
            except Exception as seek_exc:
                print(
                    f"[fallback-worker][ERROR] Kafka seek failed ({type(seek_exc).__name__})",
                    flush=True,
                )
        sleep_fn(backoff, is_stopping)
        return min(backoff * 2, 30), consecutive_failures


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    input_topic = os.getenv("INPUT_TOPIC", "transactions_input")
    alert_topic = os.getenv("ALERT_TOPIC", "fraud_alerts")
    group_id = os.getenv("KAFKA_GROUP_ID", "fallback-rule-worker-v1")
    mongo_uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    mongo_db = os.getenv("MONGO_DB_NAME", "fraud_detection_db")
    tx_col_name = os.getenv("MONGO_COLLECTION_NAME", "transactions_log")
    hb_col_name = os.getenv("HEARTBEAT_COLLECTION_NAME", "service_heartbeats")
    watched_service = os.getenv("WATCHED_SERVICE", "consumer-hybrid-v3")
    service_name = os.getenv("SERVICE_NAME", "fallback-rule-worker")
    model_version = os.getenv("MODEL_VERSION", "fallback_rules")
    timeout_sec = float(os.getenv("HEARTBEAT_TIMEOUT_SEC", "10"))
    poll_interval = float(os.getenv("POLL_INTERVAL_SEC", "2"))

    try:
        os.remove(READY_FILE)
    except FileNotFoundError:
        pass

    mongo_client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    db = mongo_client[mongo_db]
    mongo_client.admin.command("ping")
    tx_col = db[tx_col_name]
    hb_col = db[hb_col_name]
    tx_col.create_index([("transaction_id", 1), ("model_version", 1)], unique=True)
    tx_col.create_index([("processed_at", -1)])

    consumer = KafkaConsumer(
        input_topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )
    consumer.topics()
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
        linger_ms=20,
    )

    with open(READY_FILE, "w", encoding="utf-8"):
        pass
    print(
        f"[fallback-worker] Watching={watched_service} timeout={timeout_sec}s "
        f"topic={input_topic} group={group_id}",
        flush=True,
    )

    stopping = False

    def _handle_signal(*_):
        nonlocal stopping
        stopping = True
        print("[fallback-worker] Shutdown signal received, stopping...", flush=True)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    started_at = time.time()
    prev_degraded: bool | None = None
    last_hb_check = 0.0
    consecutive_failures = 0
    backoff = 1

    try:
        while not stopping:
            now = time.time()
            try:
                degraded, last_hb_check = sync_heartbeat_if_due(
                    hb_col,
                    watched_service,
                    service_name,
                    prev_degraded,
                    last_hb_check,
                    now,
                    timeout_sec,
                    poll_interval,
                    started_at,
                )
                prev_degraded = degraded
            except Exception as exc:
                print(f"[fallback-worker][ERROR] Heartbeat check failed ({type(exc).__name__})", flush=True)
                consecutive_failures = update_ready_state(False, consecutive_failures)
                _sleep_with_stop(backoff, lambda: stopping)
                backoff = min(backoff * 2, 30)
                continue

            backoff, consecutive_failures = poll_and_process_once(
                consumer,
                producer,
                tx_col,
                alert_topic,
                model_version,
                degraded,
                backoff,
                consecutive_failures,
                lambda: stopping,
            )
    finally:
        try:
            os.remove(READY_FILE)
        except FileNotFoundError:
            pass
        consumer.close()
        producer.close()
        mongo_client.close()
        print("[fallback-worker] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
