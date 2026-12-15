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


def parse_alert(raw: bytes | None) -> dict | None:
    """Airlock trust-boundary sanitizer: validate payload and keep only the 7 safe fields."""
    if raw is None:
        return None
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return None
    if not isinstance(data, dict):
        return None

    raw_tx = data.get("transaction_id")
    if raw_tx is None or isinstance(raw_tx, bool):
        return None
    tx_id = str(raw_tx).strip()
    if not tx_id:
        return None

    amount = _finite_num(data.get("amount"))
    fraud_score = _finite_num(data.get("fraud_score"))
    if amount is None or fraud_score is None:
        return None

    return {
        "transaction_id": tx_id,
        "run_id": str(data.get("run_id") or "").strip() or "unknown",
        "amount": amount,
        "fraud_score": fraud_score,
        "risk_level": str(data.get("risk_level") or "").strip() or "MEDIUM",
        "model_version": str(data.get("model_version") or "").strip() or "unknown",
        "event_timestamp": _finite_num(data.get("event_timestamp")),
    }


def mark_seen(seen: OrderedDict, key: tuple[str, str], max_size: int = 5000) -> None:
    # shortcut: in-memory dedup resets on container restart; move to Redis/Mongo if running multiple replicas.
    seen[key] = None
    seen.move_to_end(key)
    while len(seen) > max_size:
        seen.popitem(last=False)


def send_alert(alert: dict) -> bool:
    # TODO(TEAM-ALERT): Thay phần in log này bằng gọi Telegram/Discord webhook + cooldown chống spam.
    print(
        f"[alert-worker][{alert['risk_level']}][{alert['model_version']}] "
        f"tx={alert['transaction_id']} run={alert['run_id']} "
        f"amount=${alert['amount']:.2f} score={alert['fraud_score']:.4f}",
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

    try:
        while not stopping:
            records = consumer.poll(timeout_ms=1000)
            failed = False
            for tp, msgs in records.items():
                last_ok_offset = None
                for msg in msgs:
                    if stopping:
                        consumer.seek(tp, msg.offset)
                        break
                    alert = parse_alert(msg.value)
                    if alert is None:
                        print(
                            f"[alert-worker][WARN] Skipping invalid message partition={tp.partition} offset={msg.offset}",
                            flush=True,
                        )
                        last_ok_offset = msg.offset
                        continue
                    key = (alert["transaction_id"], alert["model_version"])
                    if key in seen:
                        seen.move_to_end(key)
                        last_ok_offset = msg.offset
                        continue
                    try:
                        ok = send_alert(alert)
                    except Exception as exc:
                        print(f"[alert-worker][ERROR] Failed sending alert: {exc}", flush=True)
                        ok = False
                    if not ok:
                        consumer.seek(tp, msg.offset)
                        failed = True
                        break
                    mark_seen(seen, key, max_seen)
                    last_ok_offset = msg.offset

                if last_ok_offset is not None:
                    consumer.commit(offsets={tp: OffsetAndMetadata(last_ok_offset + 1, "")})

            if failed and not stopping:
                time.sleep(1)
    finally:
        try:
            os.remove(READY_FILE)
        except FileNotFoundError:
            pass
        consumer.close()
        print("[alert-worker] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
