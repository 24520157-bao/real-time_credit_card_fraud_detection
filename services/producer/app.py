import json
import os
import time
import uuid

import pandas as pd
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "transactions_input")
DATA_PATH = os.getenv("DATA_PATH", "/app/data/test_stream.csv")
RUN_ID = os.getenv("RUN_ID", f"demo-{int(time.time())}")
SEND_DELAY_SEC = float(os.getenv("SEND_DELAY_SEC", "0.1"))


def main():
    test_df = pd.read_csv(DATA_PATH)
    fraud_df = test_df[test_df["Class"] == 1].sample(15, random_state=42)
    legit_df = test_df[test_df["Class"] == 0].sample(85, random_state=42)
    demo_df = pd.concat([fraud_df, legit_df]).sample(frac=1, random_state=42).reset_index(drop=True)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=20,
    )
    print(f"[producer] Bắt đầu gửi {len(demo_df)} giao dịch (run_id={RUN_ID})...")
    try:
        for idx, row in demo_df.iterrows():
            payload = row.to_dict()
            payload["transaction_id"] = f"{RUN_ID}-{idx:03d}-{uuid.uuid4().hex[:6]}"
            payload["run_id"] = RUN_ID
            payload["event_timestamp"] = time.time()
            producer.send(INPUT_TOPIC, value=payload)
            if (idx + 1) % 20 == 0:
                producer.flush()
                print(f"[producer] Đã gửi {idx + 1}/{len(demo_df)} giao dịch")
            time.sleep(SEND_DELAY_SEC)
        producer.flush()
        print(f"[producer] Hoàn tất 100 giao dịch! (run_id={RUN_ID})")
    finally:
        producer.close()


if __name__ == "__main__":
    main()