"""Kafka Transaction Producer — hỗ trợ 3 chế độ: demo, zeroday, loadtest.

Dùng Reservoir Sampling để đọc CSV lớn (kể cả creditcard.csv 284k dòng)
trong giới hạn RAM container (mem_limit: 384m), không cần pandas.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import random
import sys
import time
import uuid

try:
    from zeroday import generate_synthetic_zeroday
except ImportError:
    from services.producer.zeroday import generate_synthetic_zeroday


def _env_str(name: str, default: str) -> str:
    val = os.getenv(name)
    return val.strip() if val and val.strip() else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return float(raw.strip())


def _parse_row(raw: dict[str, str]) -> dict:
    parsed = {}
    for k, v in raw.items():
        if k == "Class":
            parsed[k] = int(float(v))
        else:
            f = float(v)
            parsed[k] = f if math.isfinite(f) else 0.0
    return parsed


def _reservoir_add(reservoir: list[dict], item: dict, cap: int, seen: int, rng: random.Random) -> None:
    if cap <= 0:
        return
    if len(reservoir) < cap:
        reservoir.append(item)
    else:
        j = rng.randrange(seen)
        if j < cap:
            reservoir[j] = item


def sample_csv_rows(
    path: str,
    n_fraud: int,
    n_legit: int,
    seed: int = 42,
) -> tuple[list[dict], list[dict]]:
    """Đọc CSV theo kiểu streaming (Reservoir Sampling — thuật toán R của Vitter).

    Chỉ giữ tối đa n_fraud + n_legit bản ghi trong RAM tại mọi thời điểm.
    """
    rng = random.Random(seed)
    fraud_res: list[dict] = []
    legit_res: list[dict] = []
    seen_fraud = 0
    seen_legit = 0

    with open(path, newline="", encoding="utf-8") as f:
        for raw in csv.DictReader(f):
            cls = int(float(raw["Class"]))
            if cls == 1:
                seen_fraud += 1
                _reservoir_add(fraud_res, raw, n_fraud, seen_fraud, rng)
            else:
                seen_legit += 1
                _reservoir_add(legit_res, raw, n_legit, seen_legit, rng)

    return [_parse_row(r) for r in fraud_res], [_parse_row(r) for r in legit_res]


def load_demo_rows(
    path: str,
    n_fraud: int = 15,
    n_legit: int = 75,
    n_zeroday: int = 10,
    seed: int = 42,
) -> list[dict]:
    """Tải hỗn hợp giao dịch demo (legit + known fraud + synthetic zero-day)."""
    need_legit = n_legit + n_zeroday
    fraud_rows, legit_rows = sample_csv_rows(path, n_fraud=n_fraud, n_legit=need_legit, seed=seed)

    rng = random.Random(seed)
    rng.shuffle(legit_rows)
    base_for_zd = legit_rows[:n_zeroday]
    normal_rows = legit_rows[n_zeroday : n_zeroday + n_legit]

    for r in fraud_rows:
        r["is_synthetic_zeroday"] = False
    for r in normal_rows:
        r["is_synthetic_zeroday"] = False

    zd_rows = generate_synthetic_zeroday(base_for_zd, n=n_zeroday, seed=seed) if n_zeroday > 0 else []

    picked = fraud_rows + normal_rows + zd_rows
    rng.shuffle(picked)
    return picked


def build_rows(mode: str, path: str, total: int, seed: int = 42) -> list[dict]:
    """Sinh danh sách giao dịch tương ứng từng chế độ (demo / zeroday / loadtest)."""
    if total <= 0:
        return []

    if mode == "demo":
        n_fraud = max(1, round(total * 0.15)) if total >= 3 else 0
        n_zd = max(1, round(total * 0.10)) if total >= 3 else 0
        n_legit = max(0, total - n_fraud - n_zd)
        return load_demo_rows(path, n_fraud=n_fraud, n_legit=n_legit, n_zeroday=n_zd, seed=seed)

    if mode == "zeroday":
        _, legit_rows = sample_csv_rows(path, n_fraud=0, n_legit=total, seed=seed)
        return generate_synthetic_zeroday(legit_rows, n=total, seed=seed)

    if mode == "loadtest":
        n_fraud = max(1, round(total * 0.10))
        n_legit = max(0, total - n_fraud)
        return load_demo_rows(path, n_fraud=n_fraud, n_legit=n_legit, n_zeroday=0, seed=seed)

    raise ValueError(f"Unsupported mode: {mode}")


def build_payload(row: dict, run_id: str, idx: int, now: float | None = None) -> dict:
    payload = dict(row)
    payload["transaction_id"] = f"{run_id}-{idx:04d}-{uuid.uuid4().hex[:6]}"
    payload["run_id"] = run_id
    payload["event_timestamp"] = time.time() if now is None else float(now)
    payload["is_synthetic_zeroday"] = bool(payload.get("is_synthetic_zeroday", False))
    return payload


def _row_tag(payload: dict) -> str:
    if payload.get("is_synthetic_zeroday"):
        return "[SYNTHETIC ZERODAY]"
    if int(payload.get("Class", 0)) == 1:
        return "[KNOWN FRAUD]"
    return "[LEGIT]"


def compute_percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def _create_kafka_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
        linger_ms=20,
    )


def run_stream(
    rows: list[dict],
    bootstrap: str,
    topic: str,
    run_id: str,
    delay: float,
    dry_run: bool = False,
) -> None:
    if dry_run:
        sample_n = min(10, len(rows))
        print(f"[producer][DRY-RUN] Hiển thị {sample_n}/{len(rows)} payload mẫu (run_id={run_id}):")
        for idx, row in enumerate(rows[:sample_n]):
            payload = build_payload(row, run_id=run_id, idx=idx)
            raw_json = json.dumps(payload, allow_nan=False)
            print(f"  {_row_tag(payload)} {payload['transaction_id']} | Amount=${payload['Amount']:.2f}")
            if idx == 0:
                print(f"  Sample JSON: {raw_json}")
        return

    producer = _create_kafka_producer(bootstrap)
    print(f"[producer] Bắt đầu gửi {len(rows)} giao dịch tới {topic} (run_id={run_id})...", flush=True)
    futures = []
    try:
        for idx, row in enumerate(rows):
            payload = build_payload(row, run_id=run_id, idx=idx)
            futures.append(producer.send(topic, value=payload))
            print(
                f"[producer] {idx + 1:03d}/{len(rows)} {_row_tag(payload):<19} "
                f"{payload['transaction_id']} | Amount=${payload['Amount']:.2f}",
                flush=True,
            )
            if (idx + 1) % 20 == 0:
                producer.flush()
                for fut in futures:
                    fut.get(timeout=10)
                futures.clear()
            if delay > 0:
                time.sleep(delay)
        if futures:
            producer.flush()
            for fut in futures:
                fut.get(timeout=10)
        print(f"[producer] Hoàn tất {len(rows)} giao dịch! (run_id={run_id})", flush=True)
    finally:
        producer.close()


def run_loadtest(
    rows: list[dict],
    bootstrap: str,
    topic: str,
    run_id: str,
    rates: list[str],
    dry_run: bool = False,
) -> None:
    if dry_run:
        print(f"[producer][DRY-RUN] Loadtest sẵn sàng: {len(rows)} mẫu × rates={rates}")
        for idx, row in enumerate(rows[:3]):
            payload = build_payload(row, run_id=f"{run_id}-dry", idx=idx)
            json.dumps(payload, allow_nan=False)
        return

    producer = _create_kafka_producer(bootstrap)
    print("\n=== KẾT QUẢ LOAD TEST KAFKA PRODUCER ===")
    print(f"{'Target Rate':>12} | {'Sent':>6} | {'Elapsed(s)':>10} | {'Throughput':>12} | {'p50(ms)':>8} | {'p95(ms)':>8} | {'p99(ms)':>8}")
    print("-" * 82)
    try:
        for rate_str in rates:
            is_max = rate_str.strip().lower() == "max"
            interval = 0.0 if is_max else 1.0 / float(rate_str)
            sub_run_id = f"{run_id}-r{rate_str}"
            latencies_ms: list[float] = []
            start_all = time.perf_counter()

            for idx, row in enumerate(rows):
                payload = build_payload(row, run_id=sub_run_id, idx=idx)
                t0 = time.perf_counter()
                fut = producer.send(topic, value=payload)
                fut.get(timeout=10)
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)

                if interval > 0:
                    target_t = start_all + (idx + 1) * interval
                    sleep_for = target_t - time.perf_counter()
                    if sleep_for > 0:
                        time.sleep(sleep_for)

            elapsed = max(time.perf_counter() - start_all, 1e-6)
            tput = len(rows) / elapsed
            print(
                f"{rate_str:>12} | {len(rows):>6d} | {elapsed:>10.2f} | {tput:>9.1f}/s | "
                f"{compute_percentile(latencies_ms, 50):>8.2f} | "
                f"{compute_percentile(latencies_ms, 95):>8.2f} | "
                f"{compute_percentile(latencies_ms, 99):>8.2f}",
                flush=True,
            )
    finally:
        producer.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    default_mode = _env_str("PRODUCER_MODE", "demo").lower()
    parser = argparse.ArgumentParser(description="IE212 Kafka Transaction Producer")
    parser.add_argument("--mode", choices=["demo", "zeroday", "loadtest"], default=default_mode)
    parser.add_argument("--total", type=int, default=None, help="Tổng số giao dịch (mặc định: demo=100, zeroday=20, loadtest=500)")
    parser.add_argument("--delay", type=float, default=_env_float("SEND_DELAY_SEC", 0.05), help="Độ trễ giữa các GD (giây)")
    parser.add_argument("--rates", nargs="+", default=["50", "200", "500", "max"], help="Các mức tx/s cho --mode loadtest")
    parser.add_argument("--run-id", default=os.getenv("RUN_ID", ""), help="Mã phiên chạy (để trống tự sinh)")
    parser.add_argument("--data-path", default=_env_str("DATA_PATH", "/app/data/test_stream.csv"))
    parser.add_argument("--bootstrap", default=_env_str("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=_env_str("INPUT_TOPIC", "transactions_input"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dry-run", action="store_true", help="Chỉ kiểm tra payload JSON, không kết nối Kafka")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    args = parse_args(argv)
    default_totals = {"demo": 100, "zeroday": 20, "loadtest": 500}
    total = args.total if args.total is not None else default_totals[args.mode]
    run_id = args.run_id.strip() if args.run_id and args.run_id.strip() else f"{args.mode}-{int(time.time())}"

    rows = build_rows(mode=args.mode, path=args.data_path, total=total, seed=args.seed)
    if args.mode == "loadtest":
        run_loadtest(rows, bootstrap=args.bootstrap, topic=args.topic, run_id=run_id, rates=args.rates, dry_run=args.dry_run)
    else:
        run_stream(rows, bootstrap=args.bootstrap, topic=args.topic, run_id=run_id, delay=args.delay, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
