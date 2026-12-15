from collections import OrderedDict
import json
import math
import os
import signal
import time

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata

try:
    from notifier import AlertNotifier
except ImportError:
    from services.alert_worker.notifier import AlertNotifier

ALLOWED_FIELDS = (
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


def parse_alert(raw: bytes | None) -> dict | None:
    """Airlock trust-boundary sanitizer: validate payload and keep only the 11 safe fields (Contract 3.3)."""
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
        "model_version": _safe_str(data.get("model_version")) or "unknown",
        "amount": amount,
        "fraud_score": fraud_score,
        "anomaly_score": _finite_num(data.get("anomaly_score")),
        "risk_tier": _safe_str(data.get("risk_tier")) or _safe_str(data.get("risk_level")) or "MEDIUM",
        "recommended_action": _safe_str(data.get("recommended_action")),
        "degraded_mode": data.get("degraded_mode") is True,
        "latency_ms": _finite_num(data.get("latency_ms")),
        "event_timestamp": _finite_num(data.get("event_timestamp")),
    }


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


def mark_seen(seen: OrderedDict, key: tuple[str, str], max_size: int = 5000) -> None:
    # shortcut: in-memory dedup resets on container restart; move to Redis/Mongo if running multiple replicas.
    seen[key] = None
    seen.move_to_end(key)
    while len(seen) > max_size:
        seen.popitem(last=False)


def send_alerts(alerts: list[dict], notifier: AlertNotifier | None = None) -> bool:
    """Gửi theo batch. Trả True nếu đã gửi hoặc chủ động bỏ qua (cooldown / ALERT_ENABLED=false);
    chỉ trả False (hoặc raise) khi gặp lỗi tạm thời cần retry."""
    for alert in alerts:
        degraded = "[DEGRADED]" if alert["degraded_mode"] else ""
        extra = ""
        if alert["recommended_action"]:
            extra += f" action={alert['recommended_action']}"
        if alert["anomaly_score"] is not None:
            extra += f" anomaly={alert['anomaly_score']:.4f}"
        if alert["latency_ms"] is not None:
            extra += f" latency={alert['latency_ms']:.1f}ms"
        print(
            f"[alert-worker]{degraded}[{alert['risk_tier']}][{alert['model_version']}] "
            f"tx={alert['transaction_id']} run={alert['run_id']} "
            f"amount=${alert['amount']:.2f} score={alert['fraud_score']:.4f}{extra}",
            flush=True,
        )
    active_notifier = notifier if notifier is not None else AlertNotifier.from_env()
    return active_notifier.deliver_batch(alerts) != "failed"


def _sleep_with_stop(seconds: int, is_stopping) -> None:
    for _ in range(seconds):
        if is_stopping():
            break
        time.sleep(1)


def process_once(
    consumer,
    seen: OrderedDict[tuple[str, str], None],
    max_seen: int,
    backoff: int,
    consecutive_failures: int,
    send_failed: bool,
    is_stopping,
    send_fn=send_alerts,
    ready_file: str = READY_FILE,
    sleep_fn=_sleep_with_stop,
) -> tuple[int, int, bool]:
    try:
        records = consumer.poll(timeout_ms=1000)
    except KafkaError as exc:
        print(f"[alert-worker][ERROR] Kafka poll failed ({type(exc).__name__})", flush=True)
        consecutive_failures = update_ready_state(False, consecutive_failures, ready_file=ready_file)
        sleep_fn(backoff, is_stopping)
        return min(backoff * 2, 30), consecutive_failures, send_failed

    if not records:
        # Khôi phục /tmp/ready khi Kafka hồi lại trên topic rỗng, nhưng không xóa lỗi của send_alerts()
        if consecutive_failures > 0 and not send_failed:
            consecutive_failures = update_ready_state(True, consecutive_failures, ready_file=ready_file)
            backoff = 1
        return backoff, consecutive_failures, send_failed

    batch_alerts: list[dict] = []
    batch_keys: list[tuple[str, str]] = []
    batch_key_set: set[tuple[str, str]] = set()
    first_offsets: dict = {}
    last_offsets: dict = {}

    for tp, msgs in records.items():
        for msg in msgs:
            if is_stopping():
                try:
                    consumer.seek(tp, msg.offset)
                except KafkaError:
                    pass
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
            ok = bool(send_fn(batch_alerts))
        except Exception as exc:
            # Chỉ in tên lớp ngoại lệ để không lộ token/webhook URL ra log
            print(f"[alert-worker][ERROR] send_alerts failed ({type(exc).__name__})", flush=True)
            ok = False
        send_failed = not ok
        consecutive_failures = update_ready_state(ok, consecutive_failures, ready_file=ready_file)

    if ok:
        for key in batch_keys:
            mark_seen(seen, key, max_seen)
        if last_offsets:
            try:
                consumer.commit(
                    offsets={tp: OffsetAndMetadata(off + 1, "", -1) for tp, off in last_offsets.items()}
                )
            except KafkaError as exc:
                print(f"[alert-worker][ERROR] Kafka commit failed ({type(exc).__name__})", flush=True)
                consecutive_failures = update_ready_state(False, consecutive_failures, ready_file=ready_file)
                sleep_fn(backoff, is_stopping)
                return min(backoff * 2, 30), consecutive_failures, send_failed
            if consecutive_failures > 0 and not send_failed:
                consecutive_failures = update_ready_state(True, consecutive_failures, ready_file=ready_file)
        return 1, consecutive_failures, send_failed

    for tp, off in first_offsets.items():
        try:
            consumer.seek(tp, off)
        except KafkaError as exc:
            print(f"[alert-worker][ERROR] Kafka seek failed ({type(exc).__name__})", flush=True)
    sleep_fn(backoff, is_stopping)
    return min(backoff * 2, 30), consecutive_failures, send_failed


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

    notifier = AlertNotifier.from_env()
    seen: OrderedDict[tuple[str, str], None] = OrderedDict()
    backoff = 1
    consecutive_failures = 0
    send_failed = False

    try:
        while not stopping:
            backoff, consecutive_failures, send_failed = process_once(
                consumer,
                seen,
                max_seen,
                backoff,
                consecutive_failures,
                send_failed,
                lambda: stopping,
                send_fn=lambda batch: send_alerts(batch, notifier=notifier),
            )
    finally:
        try:
            os.remove(READY_FILE)
        except FileNotFoundError:
            pass
        consumer.close()
        print("[alert-worker] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
