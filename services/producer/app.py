import csv
import json
import os
import random
import time
import uuid

from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "transactions_input")
DATA_PATH = os.getenv("DATA_PATH", "/app/data/test_stream.csv")
RUN_ID = os.getenv("RUN_ID", f"demo-{int(time.time())}")
SEND_DELAY_SEC = float(os.getenv("SEND_DELAY_SEC", "0.1"))


def load_demo_rows(path: str, n_fraud: int = 15, n_legit: int = 85, seed: int = 42) -> list[dict]:
    fraud, legit = [], []
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            (fraud if int(float(row["Class"])) == 1 else legit).append(row)
    rng = random.Random(seed)
    picked = rng.sample(fraud, min(n_fraud, len(fraud))) + rng.sample(legit, min(n_legit, len(legit)))
    rng.shuffle(picked)
    return [{k: (int(float(v)) if k == "Class" else float(v)) for k, v in r.items()} for r in picked]


def main():
    demo_rows = load_demo_rows(DATA_PATH)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
        linger_ms=20,
    )
    print(f"[producer] Bắt đầu gửi {len(demo_rows)} giao dịch (run_id={RUN_ID})...")
    futures = []
    try:
        for idx, row in enumerate(demo_rows):
            payload = dict(row)
            payload["transaction_id"] = f"{RUN_ID}-{idx:03d}-{uuid.uuid4().hex[:6]}"
            payload["run_id"] = RUN_ID
            payload["event_timestamp"] = time.time()
            futures.append(producer.send(INPUT_TOPIC, value=payload))
            if (idx + 1) % 20 == 0:
                producer.flush()
                for fut in futures:
                    fut.get(timeout=10)
                futures.clear()
                print(f"[producer] Đã gửi {idx + 1}/{len(demo_rows)} giao dịch")
            time.sleep(SEND_DELAY_SEC)
        if futures:
            producer.flush()
            for fut in futures:
                fut.get(timeout=10)
        print(f"[producer] Hoàn tất {len(demo_rows)} giao dịch! (run_id={RUN_ID})")
    finally:
        producer.close()


if __name__ == "__main__":
    main()