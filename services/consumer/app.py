import json
import math
import os
import signal
import time

from kafka import KafkaProducer
from pymongo import MongoClient, UpdateOne

V_COLS = [f"V{i}" for i in range(1, 29)]
FEATURE_COLS = ["Amount"] + V_COLS
ALERT_TIERS = {"HIGH", "MEDIUM_ZERODAY"}


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _finite(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def classify_rf_only(score: float, threshold: float) -> dict:
    if float(score) >= float(threshold):
        return {
            "prediction": 1,
            "is_anomaly": False,
            "risk_tier": "HIGH",
            "status": "FRAUD",
            "recommended_action": "BLOCK_CARD",
        }
    return {
        "prediction": 0,
        "is_anomaly": False,
        "risk_tier": "LOW",
        "status": "LEGIT",
        "recommended_action": "ALLOW",
    }


def build_mongo_doc(
    row: dict,
    model_version: str,
    threshold: float,
    processed_at: float,
    *,
    anomaly_score: float | None = None,
    hybrid_scorer=None,
    publish_alerts: bool = True,
) -> dict:
    score = float(row["fraud_score"])
    if hybrid_scorer is not None and anomaly_score is not None:
        anom = float(anomaly_score)
        res = hybrid_scorer.classify(score, anom)
    else:
        anom = None
        res = classify_rf_only(score, threshold)

    risk_tier = str(res["risk_tier"])
    ev_ts = _finite(row.get("event_timestamp"))
    latency_ms = round((processed_at - ev_ts) * 1000, 2) if ev_ts is not None else 0.0
    raw_class = _finite(row.get("Class"))
    raw_time = _finite(row.get("Time"))
    alert_queued = bool(publish_alerts and risk_tier in ALERT_TIERS)
    return {
        "transaction_id": str(row["transaction_id"]),
        "run_id": row.get("run_id") or "unknown",
        "model_version": model_version,
        "Time": raw_time,
        "Amount": float(row["Amount"]),
        "actual_class": int(raw_class) if raw_class is not None else None,
        "is_synthetic_zeroday": row.get("is_synthetic_zeroday") is True,
        "prediction": int(res["prediction"]),
        "fraud_score": score,
        "anomaly_score": anom,
        "is_anomaly": bool(res["is_anomaly"]),
        "risk_tier": risk_tier,
        "status": str(res["status"]),
        "recommended_action": str(res["recommended_action"]),
        "alert_queued": alert_queued,
        "degraded_mode": False,
        "event_timestamp": ev_ts if ev_ts is not None else processed_at,
        "processed_at": processed_at,
        "latency_ms": latency_ms,
    }


def build_alert_payload(doc: dict) -> dict:
    """Airlock: chỉ xuất 11 trường metadata an toàn (Contract 3.3), tuyệt đối không kèm V1..V28."""
    return {
        "transaction_id": doc["transaction_id"],
        "run_id": doc["run_id"],
        "model_version": doc["model_version"],
        "amount": doc["Amount"],
        "fraud_score": doc["fraud_score"],
        "anomaly_score": doc["anomaly_score"],
        "risk_tier": doc["risk_tier"],
        "recommended_action": doc["recommended_action"],
        "degraded_mode": bool(doc.get("degraded_mode", False)),
        "latency_ms": doc["latency_ms"],
        "event_timestamp": doc["event_timestamp"],
    }


def write_heartbeat(
    hb_col,
    service_name: str,
    model_version: str,
    status: str,
    now: float | None = None,
) -> None:
    ts = time.time() if now is None else float(now)
    hb_col.update_one(
        {"_id": service_name},
        {
            "$set": {
                "service": service_name,
                "model_version": model_version,
                "last_seen": ts,
                "status": status,
            }
        },
        upsert=True,
    )


def ensure_topics(bootstrap: str, topics: list[str]) -> None:
    """Create Kafka topics upfront so Spark subscribe does not crash-loop on a fresh broker."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        for name in dict.fromkeys(t for t in topics if t):
            try:
                admin.create_topics([NewTopic(name=name, num_partitions=1, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def process_rows(
    row_dicts: list[dict],
    col,
    alert_producer,
    alert_topic: str,
    model_version: str,
    threshold: float,
    *,
    hybrid_scorer=None,
    publish_alerts: bool = True,
    batch_id: int = 0,
    now: float | None = None,
) -> list[dict]:
    if not row_dicts:
        return []
    anomaly_scores = (
        hybrid_scorer.score_anomaly_batch(row_dicts)
        if hybrid_scorer is not None
        else [None] * len(row_dicts)
    )
    processed_at = time.time() if now is None else float(now)
    docs = [
        build_mongo_doc(
            r,
            model_version,
            threshold,
            processed_at,
            anomaly_score=None if anom is None else float(anom),
            hybrid_scorer=hybrid_scorer,
            publish_alerts=publish_alerts,
        )
        for r, anom in zip(row_dicts, anomaly_scores)
    ]

    ops = [
        UpdateOne(
            {"transaction_id": d["transaction_id"], "model_version": d["model_version"]},
            {"$set": d},
            upsert=True,
        )
        for d in docs
    ]
    col.bulk_write(ops, ordered=False)

    alerts = []
    if alert_producer is not None:
        alerts = [build_alert_payload(d) for d in docs if d["alert_queued"]]
        futures = [alert_producer.send(alert_topic, value=a) for a in alerts]
        if futures:
            alert_producer.flush()
            for fut in futures:
                fut.get(timeout=10)

    n_high = sum(1 for d in docs if d["risk_tier"] == "HIGH")
    n_zd = sum(1 for d in docs if d["risk_tier"] == "MEDIUM_ZERODAY")
    print(
        f"[consumer:{model_version}][batch {batch_id}] {len(docs)} tx | "
        f"HIGH={n_high} | ZERODAY={n_zd} | alerts={len(alerts)}",
        flush=True,
    )
    return docs


def main():
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    input_topic = os.getenv("INPUT_TOPIC", "transactions_input")
    alert_topic = os.getenv("ALERT_TOPIC", "fraud_alerts")
    mongo_uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    mongo_db = os.getenv("MONGO_DB_NAME", "fraud_detection_db")
    mongo_col_name = os.getenv("MONGO_COLLECTION_NAME", "transactions_log")
    hb_col_name = os.getenv("HEARTBEAT_COLLECTION_NAME", "service_heartbeats")
    model_path = os.getenv("MODEL_PATH", "/app/models/fraud_rf_v2")
    model_if_path = os.getenv("MODEL_IF_PATH", "/app/models/isolation_forest.joblib")
    threshold_path = os.getenv("THRESHOLD_PATH", "/app/models/threshold.json")
    model_version = os.getenv("MODEL_VERSION", "rf_v2")
    service_name = os.getenv("SERVICE_NAME") or f"consumer-{model_version}"
    scoring_mode = (os.getenv("SCORING_MODE") or "rf_only").strip().lower()
    if scoring_mode not in {"rf_only", "hybrid"}:
        raise ValueError(f"Unsupported SCORING_MODE: {scoring_mode}")
    publish_alerts = _env_bool("PUBLISH_ALERTS", True)
    heartbeat_enabled = _env_bool("HEARTBEAT_ENABLED", False)
    heartbeat_interval_sec = float((os.getenv("HEARTBEAT_INTERVAL_SEC") or "").strip() or "3")
    checkpoint_dir = os.getenv("CHECKPOINT_DIR", "/app/checkpoint")
    driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "768m")

    hybrid_scorer = None
    if scoring_mode == "hybrid":
        try:
            from hybrid_scorer import HybridScorer
        except ImportError:
            from services.consumer.hybrid_scorer import HybridScorer

        hybrid_scorer = HybridScorer(model_if_path, threshold_path)
        threshold = hybrid_scorer.threshold
    else:
        with open(threshold_path, encoding="utf-8") as f:
            threshold = float(json.load(f)["threshold"])

    mongo_client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    db = mongo_client[mongo_db]
    col = db[mongo_col_name]
    hb_col = db[hb_col_name]
    col.create_index([("transaction_id", 1), ("model_version", 1)], unique=True)
    col.create_index([("processed_at", -1)])
    col.create_index([("run_id", 1), ("model_version", 1), ("processed_at", -1)])

    alert_producer = (
        KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
            linger_ms=20,
        )
        if publish_alerts
        else None
    )

    spark = (
        SparkSession.builder.appName(f"IE212-Consumer-{model_version}")
        .master("local[2]")
        .config("spark.driver.memory", driver_mem)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        # Git on Windows converts model *.txt to CRLF, breaking Hadoop .crc checksums
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    loaded_model = PipelineModel.load(model_path)
    print(
        f"[consumer:{model_version}] Loaded | mode={scoring_mode} | "
        f"threshold={threshold:.4f} | publish_alerts={publish_alerts} | heartbeat={heartbeat_enabled}",
        flush=True,
    )

    fields = [
        StructField("transaction_id", StringType()),
        StructField("run_id", StringType()),
        StructField("event_timestamp", DoubleType()),
        StructField("Time", DoubleType()),
        *[StructField(f"V{i}", DoubleType()) for i in range(1, 29)],
        StructField("Amount", DoubleType()),
        StructField("Class", DoubleType()),
        StructField("is_synthetic_zeroday", BooleanType()),
    ]
    schema = StructType(fields)

    ensure_topics(bootstrap, [input_topic, *([alert_topic] if publish_alerts else [])])

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", input_topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )

    parsed = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d")).select("d.*")

    valid_cond = F.col("transaction_id").isNotNull() & (F.length(F.trim(F.col("transaction_id"))) > 0)
    for c in FEATURE_COLS:
        valid_cond = (
            valid_cond
            & F.col(c).isNotNull()
            & ~F.isnan(F.col(c))
            & ~F.col(c).isin(float("inf"), float("-inf"))
        )
    clean = parsed.filter(valid_cond)

    select_cols = [
        "transaction_id",
        "run_id",
        "event_timestamp",
        "Time",
        "Amount",
        "Class",
        "is_synthetic_zeroday",
        "fraud_score",
    ]
    if scoring_mode == "hybrid":
        select_cols.extend(V_COLS)

    scored = (
        loaded_model.transform(clean)
        .withColumn("fraud_score", vector_to_array("probability")[1])
        .select(*select_cols)
    )

    def process_batch(batch_df, batch_id):
        # shortcut: collect() gathers micro-batch rows on driver (single-node Docker); switch to foreachPartition for a multi-node Spark cluster.
        rows = batch_df.collect()
        if not rows:
            return
        process_rows(
            [r.asDict() for r in rows],
            col,
            alert_producer,
            alert_topic,
            model_version,
            threshold,
            hybrid_scorer=hybrid_scorer,
            publish_alerts=publish_alerts,
            batch_id=batch_id,
        )

    query = (
        scored.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="1 second")
        .start()
    )
    stopping = False

    def _handle_sigterm(*_):
        nonlocal stopping
        stopping = True
        print(f"[consumer:{model_version}] SIGTERM received, stopping...", flush=True)

    signal.signal(signal.SIGTERM, _handle_sigterm)

    last_hb = 0.0
    if heartbeat_enabled:
        try:
            write_heartbeat(hb_col, service_name, model_version, "ALIVE")
            last_hb = time.monotonic()
        except Exception as exc:
            print(f"[consumer:{model_version}][WARN] Initial heartbeat failed ({type(exc).__name__})", flush=True)

    try:
        while query.isActive and not stopping:
            query.awaitTermination(1)
            if (
                heartbeat_enabled
                and query.isActive
                and not stopping
                and (time.monotonic() - last_hb) >= heartbeat_interval_sec
            ):
                try:
                    write_heartbeat(hb_col, service_name, model_version, "ALIVE")
                    last_hb = time.monotonic()
                except Exception as exc:
                    print(f"[consumer:{model_version}][WARN] Heartbeat failed ({type(exc).__name__})", flush=True)
    finally:
        if heartbeat_enabled:
            try:
                write_heartbeat(hb_col, service_name, model_version, "STOPPED")
            except Exception as exc:
                print(f"[consumer:{model_version}][WARN] Final heartbeat failed ({type(exc).__name__})", flush=True)
        if query.isActive:
            query.stop()
        spark.stop()
        if alert_producer is not None:
            alert_producer.close()
        mongo_client.close()
        print(f"[consumer:{model_version}] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
