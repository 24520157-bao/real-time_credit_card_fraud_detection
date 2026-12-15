import json
import math
import os
import signal
import time

from kafka import KafkaProducer
from pymongo import MongoClient, UpdateOne

FEATURE_COLS = ["Amount"] + [f"V{i}" for i in range(1, 29)]


def classify_risk(score: float, threshold: float) -> tuple[int, str]:
    pred = 1 if score >= threshold else 0
    if score >= max(threshold, 0.7):
        return pred, "HIGH"
    return pred, ("MEDIUM" if pred == 1 else "LOW")


def _finite(val) -> float | None:
    if val is None:
        return None
    f = float(val)
    return f if math.isfinite(f) else None


def build_mongo_doc(row: dict, model_version: str, threshold: float, processed_at: float) -> dict:
    score = float(row["fraud_score"])
    pred, risk = classify_risk(score, threshold)
    ev_ts = _finite(row.get("event_timestamp"))
    latency_ms = round((processed_at - ev_ts) * 1000, 2) if ev_ts is not None else 0.0
    raw_class = _finite(row.get("Class"))
    raw_time = _finite(row.get("Time"))
    return {
        "transaction_id": str(row["transaction_id"]),
        "run_id": row.get("run_id") or "unknown",
        "model_version": model_version,
        "Time": raw_time,
        "Amount": float(row["Amount"]),
        "actual_class": int(raw_class) if raw_class is not None else None,
        "prediction": pred,
        "fraud_score": score,
        "risk_level": risk,
        "status": "FRAUD" if pred == 1 else "LEGIT",
        "degraded_mode": False,
        "event_timestamp": ev_ts if ev_ts is not None else processed_at,
        "processed_at": processed_at,
        "latency_ms": latency_ms,
    }


def build_alert_payload(doc: dict) -> dict:
    """Airlock: chỉ xuất metadata an toàn, tuyệt đối không kèm V1..V28."""
    return {
        "transaction_id": doc["transaction_id"],
        "run_id": doc["run_id"],
        "amount": doc["Amount"],
        "fraud_score": doc["fraud_score"],
        "risk_level": doc["risk_level"],
        "model_version": doc["model_version"],
        "event_timestamp": doc["event_timestamp"],
    }


def main():
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    input_topic = os.getenv("INPUT_TOPIC", "transactions_input")
    alert_topic = os.getenv("ALERT_TOPIC", "fraud_alerts")
    mongo_uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    mongo_db = os.getenv("MONGO_DB_NAME", "fraud_detection_db")
    mongo_col_name = os.getenv("MONGO_COLLECTION_NAME", "transactions_log")
    # TODO(TEAM-HYBRID): Đổi MODEL_PATH / cách nạp model khi tích hợp hybrid_v3 ở Chặng 4.
    model_path = os.getenv("MODEL_PATH", "/app/model")
    threshold_path = os.getenv("THRESHOLD_PATH", "/app/threshold.json")
    model_version = os.getenv("MODEL_VERSION", "rf_v2")
    checkpoint_dir = os.getenv("CHECKPOINT_DIR", "/app/checkpoint")
    driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "768m")

    with open(threshold_path, encoding="utf-8") as f:
        threshold = float(json.load(f)["threshold"])

    mongo_client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    col = mongo_client[mongo_db][mongo_col_name]
    col.create_index([("transaction_id", 1), ("model_version", 1)], unique=True)
    col.create_index([("processed_at", -1)])

    alert_producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
        linger_ms=20,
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
    print(f"[consumer:{model_version}] Model loaded | threshold={threshold:.4f}")

    fields = [
        StructField("transaction_id", StringType()),
        StructField("run_id", StringType()),
        StructField("event_timestamp", DoubleType()),
        StructField("Time", DoubleType()),
        *[StructField(f"V{i}", DoubleType()) for i in range(1, 29)],
        StructField("Amount", DoubleType()),
        StructField("Class", DoubleType()),
    ]
    schema = StructType(fields)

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

    scored = (
        loaded_model.transform(clean)
        .withColumn("fraud_score", vector_to_array("probability")[1])
        .select("transaction_id", "run_id", "event_timestamp", "Time", "Amount", "Class", "fraud_score")
    )

    def process_batch(batch_df, batch_id):
        # shortcut: collect() gathers micro-batch rows on driver (single-node Docker); switch to foreachPartition for a multi-node Spark cluster.
        rows = batch_df.collect()
        if not rows:
            return
        processed_at = time.time()
        docs = [build_mongo_doc(r.asDict(), model_version, threshold, processed_at) for r in rows]
        ops = [
            UpdateOne(
                {"transaction_id": d["transaction_id"], "model_version": d["model_version"]},
                {"$set": d},
                upsert=True,
            )
            for d in docs
        ]
        col.bulk_write(ops, ordered=False)
        alerts = [build_alert_payload(d) for d in docs if d["prediction"] == 1]
        futures = [alert_producer.send(alert_topic, value=a) for a in alerts]
        if futures:
            alert_producer.flush()
            for fut in futures:
                fut.get(timeout=10)
        print(f"[consumer:{model_version}][batch {batch_id}] {len(docs)} tx | {len(alerts)} FRAUD")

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
        print(f"[consumer:{model_version}] SIGTERM received, stopping...")

    signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        while query.isActive and not stopping:
            query.awaitTermination(1)
    finally:
        if query.isActive:
            query.stop()
        spark.stop()
        alert_producer.close()
        mongo_client.close()
        print(f"[consumer:{model_version}] Shutdown complete.")


if __name__ == "__main__":
    main()
