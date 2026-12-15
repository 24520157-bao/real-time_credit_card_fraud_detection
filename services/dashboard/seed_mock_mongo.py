"""Seed deterministic Shadow Twin + Zero-day + DEGRADED_MODE mock data for Dashboard UI testing."""
import argparse
import os
import random
import time

from pymongo import MongoClient, UpdateOne

from app import DEFAULT_IF_THRESHOLD, mongo_client_kwargs


def _make_doc(
    tx_id: str,
    run_id: str,
    model_version: str,
    tx_time: float,
    amount: float,
    actual_class: int,
    is_zeroday: bool,
    prediction: int,
    fraud_score: float,
    anomaly_score: float | None,
    is_anomaly: bool | None,
    risk_tier: str,
    recommended_action: str,
    alert_queued: bool,
    degraded_mode: bool,
    ev_ts: float,
    latency_ms: float,
) -> dict:
    return {
        "transaction_id": tx_id,
        "run_id": run_id,
        "model_version": model_version,
        "Time": tx_time,
        "Amount": round(amount, 2),
        "actual_class": actual_class,
        "is_synthetic_zeroday": is_zeroday,
        "prediction": prediction,
        "fraud_score": round(fraud_score, 4),
        "anomaly_score": round(anomaly_score, 4) if anomaly_score is not None else None,
        "is_anomaly": is_anomaly,
        "risk_tier": risk_tier,
        "status": "FRAUD" if risk_tier == "HIGH" else ("SUSPICIOUS_ZERODAY" if risk_tier == "MEDIUM_ZERODAY" else "LEGIT"),
        "recommended_action": recommended_action,
        "alert_queued": alert_queued,
        "degraded_mode": degraded_mode,
        "event_timestamp": ev_ts,
        "processed_at": ev_ts + latency_ms / 1000.0,
        "latency_ms": round(latency_ms, 2),
    }


def build_mock_docs(run_id: str, now: float, degraded: bool = False) -> tuple[list[dict], list[dict]]:
    """Build deterministic Shadow Twin mock records (120 hybrid_v3 + 120 rf_v2) and heartbeats."""
    rng = random.Random(42)
    # 95 LOW (93 legit, 2 regular FN), 15 HIGH (13 TP, 2 FP), 10 MEDIUM_ZERODAY (all fraud caught only by IF)
    buckets = (
        [("LOW", 0, False)] * 93
        + [("LOW", 1, False)] * 2
        + [("HIGH", 1, False)] * 13
        + [("HIGH", 0, False)] * 2
        + [("MEDIUM_ZERODAY", 1, True)] * 10
    )
    rng.shuffle(buckets)

    tx_docs: list[dict] = []
    for idx, (tier, actual_class, is_zeroday) in enumerate(buckets):
        tx_id = f"{run_id}-{idx:03d}"
        ev_ts = now - (len(buckets) - idx) * 0.5
        tx_time = float(40000 + idx * 12)
        hyb_lat = rng.uniform(220.0, 520.0)
        rf_lat = rng.uniform(180.0, 420.0)

        if tier == "LOW":
            amount = rng.uniform(5.0, 260.0)
            f_score = rng.uniform(0.01, 0.28)
            a_score = rng.uniform(0.05, 0.48)
            tx_docs.append(
                _make_doc(
                    tx_id, run_id, "hybrid_v3", tx_time, amount, actual_class, False,
                    0, f_score, a_score, False, "LOW", "ALLOW", False, False, ev_ts, hyb_lat,
                )
            )
            tx_docs.append(
                _make_doc(
                    tx_id, run_id, "rf_v2", tx_time, amount, actual_class, False,
                    0, max(0.0, min(0.45, f_score + rng.uniform(-0.02, 0.02))),
                    None, None, "LOW", "ALLOW", False, False, ev_ts, rf_lat,
                )
            )
        elif tier == "HIGH":
            amount = rng.uniform(90.0, 1850.0)
            f_score = rng.uniform(0.55, 0.98)
            a_score = rng.uniform(0.45, 0.92)
            tx_docs.append(
                _make_doc(
                    tx_id, run_id, "hybrid_v3", tx_time, amount, actual_class, False,
                    1, f_score, a_score, a_score >= DEFAULT_IF_THRESHOLD, "HIGH", "BLOCK_CARD", True, False, ev_ts, hyb_lat,
                )
            )
            tx_docs.append(
                _make_doc(
                    tx_id, run_id, "rf_v2", tx_time, amount, actual_class, False,
                    1, max(0.48, min(0.99, f_score + rng.uniform(-0.03, 0.03))),
                    None, None, "HIGH", "BLOCK_CARD", False, False, ev_ts, rf_lat,
                )
            )
        else:  # MEDIUM_ZERODAY: low RF fraud_score, high IF anomaly_score -> rf_v2 misses it
            amount = rng.uniform(180.0, 1250.0)
            f_score = rng.uniform(0.05, 0.25)
            a_score = rng.uniform(0.65, 0.85)
            tx_docs.append(
                _make_doc(
                    tx_id, run_id, "hybrid_v3", tx_time, amount, actual_class, True,
                    0, f_score, a_score, True, "MEDIUM_ZERODAY", "SEND_OTP", True, False, ev_ts, hyb_lat,
                )
            )
            tx_docs.append(
                _make_doc(
                    tx_id, run_id, "rf_v2", tx_time, amount, actual_class, True,
                    0, f_score, None, None, "LOW", "ALLOW", False, False, ev_ts, rf_lat,
                )
            )

    if degraded:
        for idx in range(10):
            triggered = idx < 4
            ev_ts = now + 1.0 + idx * 0.4
            lat = rng.uniform(8.0, 35.0)
            tx_docs.append(
                _make_doc(
                    f"{run_id}-fb-{idx:02d}",
                    run_id,
                    "fallback_rules",
                    float(50000 + idx * 10),
                    rng.uniform(1200.0, 2900.0) if triggered else rng.uniform(12.0, 180.0),
                    1 if triggered else 0,
                    False,
                    1 if triggered else 0,
                    rng.uniform(0.65, 0.92) if triggered else rng.uniform(0.05, 0.25),
                    None,
                    None,
                    "HIGH" if triggered else "LOW",
                    "SEND_OTP" if triggered else "ALLOW",
                    triggered,
                    True,
                    ev_ts,
                    lat,
                )
            )
        heartbeats = [
            {
                "_id": "consumer-hybrid-v3",
                "service": "consumer-hybrid-v3",
                "model_version": "hybrid_v3",
                "last_seen": now - 30.0,
                "status": "STOPPED",
            },
            {
                "_id": "fallback-rule-worker",
                "service": "fallback-rule-worker",
                "mode": "DEGRADED_MODE",
                "degraded_mode": True,
                "last_seen": now,
                "watched_service": "consumer-hybrid-v3",
            },
        ]
    else:
        heartbeats = [
            {
                "_id": "consumer-hybrid-v3",
                "service": "consumer-hybrid-v3",
                "model_version": "hybrid_v3",
                "last_seen": now,
                "status": "ALIVE",
            },
            {
                "_id": "fallback-rule-worker",
                "service": "fallback-rule-worker",
                "mode": "STANDBY",
                "degraded_mode": False,
                "last_seen": now,
                "watched_service": "consumer-hybrid-v3",
            },
        ]
    return tx_docs, heartbeats


def main():
    parser = argparse.ArgumentParser(description="Seed MongoDB mock data for Hybrid Dashboard testing.")
    parser.add_argument("--run-id", default="mock-ui-test", help="run_id to insert (default: mock-ui-test)")
    parser.add_argument("--degraded", action="store_true", help="Also insert fallback_rules & DEGRADED_MODE heartbeats")
    parser.add_argument("--clean", action="store_true", help="Delete existing docs for --run-id before seeding")
    args = parser.parse_args()

    uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    db_name = os.getenv("MONGO_DB_NAME", "fraud_detection_db")
    col_name = os.getenv("MONGO_COLLECTION_NAME", "transactions_log")
    hb_name = os.getenv("HEARTBEAT_COLLECTION_NAME", "service_heartbeats")

    client = MongoClient(uri, serverSelectionTimeoutMS=5000, **mongo_client_kwargs(uri))
    try:
        db = client[db_name]
        tx_col = db[col_name]
        hb_col = db[hb_name]
        tx_col.create_index([("transaction_id", 1), ("model_version", 1)], unique=True)
        tx_col.create_index([("processed_at", -1)])

        if args.clean:
            deleted = tx_col.delete_many({"run_id": args.run_id}).deleted_count
            print(f"[seed_mock_mongo] Cleaned {deleted} existing docs for run_id={args.run_id}")

        tx_docs, heartbeats = build_mock_docs(args.run_id, time.time(), degraded=args.degraded)
        tx_ops = [
            UpdateOne(
                {"transaction_id": d["transaction_id"], "model_version": d["model_version"]},
                {"$set": d},
                upsert=True,
            )
            for d in tx_docs
        ]
        tx_col.bulk_write(tx_ops, ordered=False)
        for hb in heartbeats:
            hb_col.update_one({"_id": hb["_id"]}, {"$set": hb}, upsert=True)

        print(
            f"[seed_mock_mongo] Seeded {len(tx_docs)} tx docs (run_id={args.run_id}, degraded={args.degraded}) "
            f"and {len(heartbeats)} heartbeats into {db_name}.{col_name}"
        )
    finally:
        client.close()


if __name__ == "__main__":
    main()
