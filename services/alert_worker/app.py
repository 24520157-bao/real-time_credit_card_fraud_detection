from collections import OrderedDict
import json
import math
import os
import signal
import time

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata

ALLOWED_FIELDS = (
    "transaction_id",
    "run_id",
    "amount",
    "fraud_score",
    "risk_level",
    "model_version",
    "event_timestamp",
    "anomaly_score",
    "risk_tier",
    "recommended_action",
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


def parse_alert(raw: bytes | None) -> dict | None:
    """Airlock trust-boundary sanitizer: validate payload and keep only the 10 safe fields (7 core rf_v2 + 3 optional hybrid_v3)."""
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

    amount = _finite_num(data.get("amount"))
    fraud_score = _finite_num(data.get("fraud_score"))
    if amount is None or fraud_score is None:
        return None

    return {
        "transaction_id": tx_id,
        "run_id": _safe_str(data.get("run_id")) or "unknown",
        "amount": amount,
        "fraud_score": fraud_score,
        "risk_level": _safe_str(data.get("risk_level")) or "MEDIUM",
        "model_version": _safe_str(data.get("model_version")) or "unknown",
        "event_timestamp": _finite_num(data.get("event_timestamp")),
        "anomaly_score": _finite_num(data.get("anomaly_score")),
        "risk_tier": _safe_str(data.get("risk_tier")),
        "recommended_action": _safe_str(data.get("recommended_action")),
    }


def mark_seen(seen: OrderedDict, key: tuple[str, str], max_size: int = 5000) -> None:
    # shortcut: in-memory dedup resets on container restart; move to Redis/Mongo if running multiple replicas.
    seen[key] = None
    seen.move_to_end(key)
    while len(seen) > max_size:
        seen.popitem(last=False)


def send_alerts(alerts: list[dict]) -> bool:
    """Gửi theo batch. Trả True nếu đã gửi hoặc chủ động bỏ qua (cooldown / ALERT_ENABLED=false);
    chỉ trả False (hoặc raise) khi gặp lỗi tạm thời cần retry."""
    # TODO(TEAM-ALERT): Thay stub này bằng AlertNotifier.notify_batch(alerts) (Telegram/Discord + cooldown).
    for alert in alerts:
        tier = alert["risk_tier"] or alert["risk_level"]
        extra = ""
        if alert["recommended_action"]:
            extra += f" action={alert['recommended_action']}"
        if alert["anomaly_score"] is not None:
            extra += f" anomaly={alert['anomaly_score']:.4f}"
        print(
            f"[alert-worker][{tier}][{alert['model_version']}] "
            f"tx={alert['transaction_id']} run={alert['run_id']} "
            f"amount=${alert['amount']:.2f} score={alert['fraud_score']:.4f}{extra}",
            flush=True,
        )
    return True


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    alert_topic = os.getenv("ALERT_TOPIC", "fraud_alerts")
    group_id = os.getenv("KAFKA_GROUP_ID", "alert-worker-v1")
    auto_offset_reset = os.getenv("AUTO_OFFSET_RESET", "earliest")
    max_seen = int(os.getenv("DEDUP_MAX_SIZE", "5000"))

    try:
        os.remove(READY_FILE)
    except FileNotFoundError:
        pass

    consumer = KafkaConsumer(
        alert_topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=False,
    )
    consumer.topics()
    with open(READY_FILE, "w", encoding="utf-8"):
        pass
    print(
        f"[alert-worker] Listening on topic={alert_topic} group={group_id} bootstrap={bootstrap}",
        flush=True,
    )

    stopping = False

    def _handle_signal(*_):
        nonlocal stopping
        stopping = True
        print("[alert-worker] Shutdown signal received, stopping...", flush=True)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    seen: OrderedDict[tuple[str, str], None] = OrderedDict()
    backoff = 1

    try:
        while not stopping:
            records = consumer.poll(timeout_ms=1000)
            if not records:
                continue

            batch_alerts: list[dict] = []
            batch_keys: list[tuple[str, str]] = []
            batch_key_set: set[tuple[str, str]] = set()
            first_offsets: dict = {}
            last_offsets: dict = {}

            for tp, msgs in records.items():
                for msg in msgs:
                    if stopping:
                        consumer.seek(tp, msg.offset)
                        break
                    first_offsets.setdefault(tp, msg.offset)
                    alert = parse_alert(msg.value)
                    if alert is None:
                        print(
                            f"[alert-worker][WARN] Skipping invalid message partition={tp.partition} offset={msg.offset}",
                            flush=True,
                        )
                        last_offsets[tp] = msg.offset
                        continue
                    key = (alert["transaction_id"], alert["model_version"])
                    if key in seen or key in batch_key_set:
                        if key in seen:
                            seen.move_to_end(key)
                        last_offsets[tp] = msg.offset
                        continue
                    batch_alerts.append(alert)
                    batch_keys.append(key)
                    batch_key_set.add(key)
                    last_offsets[tp] = msg.offset

            ok = True
            if batch_alerts:
                try:
                    ok = bool(send_alerts(batch_alerts))
                except Exception as exc:
                    # Chỉ in tên lớp ngoại lệ để không lộ token/webhook URL ra log
                    print(f"[alert-worker][ERROR] send_alerts failed ({type(exc).__name__})", flush=True)
                    ok = False

            if ok:
                for key in batch_keys:
                    mark_seen(seen, key, max_seen)
                if last_offsets:
                    consumer.commit(
                        offsets={tp: OffsetAndMetadata(off + 1, "", -1) for tp, off in last_offsets.items()}
                    )
                backoff = 1
            else:
                for tp, off in first_offsets.items():
                    consumer.seek(tp, off)
                for _ in range(backoff):
                    if stopping:
                        break
                    time.sleep(1)
                backoff = min(backoff * 2, 30)
    finally:
        try:
            os.remove(READY_FILE)
        except FileNotFoundError:
            pass
        consumer.close()
        print("[alert-worker] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
