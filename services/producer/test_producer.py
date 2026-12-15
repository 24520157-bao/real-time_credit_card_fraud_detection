import csv
import json
import os
import tempfile

from app import load_demo_rows

with tempfile.TemporaryDirectory() as tmpdir:
    csv_path = os.path.join(tmpdir, "sample.csv")
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["Time", "V1", "Amount", "Class"])
        for i in range(5):
            writer.writerow([float(i), -1.5, 100.0 + i, 1])
        for i in range(10):
            writer.writerow([float(i + 10), 0.5, 10.0 + i, 0])

    rows_a = load_demo_rows(csv_path, n_fraud=3, n_legit=4, seed=42)
    rows_b = load_demo_rows(csv_path, n_fraud=3, n_legit=4, seed=42)

assert len(rows_a) == 7
assert sum(1 for r in rows_a if r["Class"] == 1) == 3
assert sum(1 for r in rows_a if r["Class"] == 0) == 4
assert rows_a == rows_b
for r in rows_a:
    assert isinstance(r["Amount"], float)
    assert isinstance(r["Class"], int)
    json.dumps(r, allow_nan=False)

print("test_producer.py: ALL PASSED")
