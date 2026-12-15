import csv
import json
import math
import os
import sys
import tempfile
from pathlib import Path

HERE = str(Path(__file__).resolve().parent)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from app import (
    build_payload,
    build_rows,
    compute_percentile,
    load_demo_rows,
    parse_args,
    resolve_loadtest_rates,
    sample_csv_rows,
)
from zeroday import ZERODAY_PERTURB_COLS, generate_synthetic_zeroday

HEADER = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]
RF_CORE_COLS = [f"V{i}" for i in range(1, 29) if f"V{i}" not in ZERODAY_PERTURB_COLS]


def _write_sample_csv(path: str, n_fraud: int = 10, n_legit: int = 40) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(HEADER)
        for i in range(n_fraud):
            writer.writerow([float(i)] + [-1.2] * 28 + [100.0 + i, 1])
        for i in range(n_legit):
            writer.writerow([float(i + 100)] + [0.1] * 28 + [15.0 + i, 0])


def test_reservoir_sampling_and_demo_rows():
    with tempfile.TemporaryDirectory() as tmpdir:
        csv_path = os.path.join(tmpdir, "sample.csv")
        _write_sample_csv(csv_path, n_fraud=10, n_legit=40)

        fraud, legit = sample_csv_rows(csv_path, n_fraud=4, n_legit=12, seed=42)
        assert len(fraud) == 4 and len(legit) == 12
        assert all(r["Class"] == 1 for r in fraud)
        assert all(r["Class"] == 0 for r in legit)

        rows_a = load_demo_rows(csv_path, n_fraud=3, n_legit=5, n_zeroday=2, seed=42)
        rows_b = load_demo_rows(csv_path, n_fraud=3, n_legit=5, n_zeroday=2, seed=42)
        assert len(rows_a) == 10
        assert rows_a == rows_b
        assert sum(1 for r in rows_a if r["is_synthetic_zeroday"]) == 2
        assert sum(1 for r in rows_a if not r["is_synthetic_zeroday"] and r["Class"] == 1) == 3
        assert sum(1 for r in rows_a if not r["is_synthetic_zeroday"] and r["Class"] == 0) == 5

        for r in rows_a:
            assert isinstance(r["Amount"], float) and math.isfinite(r["Amount"])
            assert isinstance(r["Class"], int)
            assert isinstance(r["is_synthetic_zeroday"], bool)
            json.dumps(r, allow_nan=False)


def test_build_rows_modes_and_payload_contract():
    with tempfile.TemporaryDirectory() as tmpdir:
        csv_path = os.path.join(tmpdir, "sample.csv")
        _write_sample_csv(csv_path, n_fraud=10, n_legit=40)

        demo_rows = build_rows("demo", csv_path, total=20, seed=42)
        assert len(demo_rows) == 20
        assert sum(1 for r in demo_rows if r["is_synthetic_zeroday"]) == 2
        assert sum(1 for r in demo_rows if not r["is_synthetic_zeroday"] and r["Class"] == 1) == 3
        assert sum(1 for r in demo_rows if not r["is_synthetic_zeroday"] and r["Class"] == 0) == 15

        zd_rows = build_rows("zeroday", csv_path, total=10, seed=42)
        assert len(zd_rows) == 10
        assert all(r["Class"] == 1 and r["is_synthetic_zeroday"] is True for r in zd_rows)

        lt_rows = build_rows("loadtest", csv_path, total=20, seed=42)
        assert len(lt_rows) == 20
        assert all(r["is_synthetic_zeroday"] is False for r in lt_rows)

        payload = build_payload(zd_rows[0], run_id="zd-test", idx=0, now=1734150000.5)
        assert payload["run_id"] == "zd-test"
        assert payload["transaction_id"].startswith("zd-test-0000-")
        assert payload["event_timestamp"] == 1734150000.5
        assert payload["is_synthetic_zeroday"] is True
        json.dumps(payload, allow_nan=False)


def test_build_rows_tops_up_when_csv_has_fewer_frauds():
    with tempfile.TemporaryDirectory() as tmpdir:
        csv_path = os.path.join(tmpdir, "small_fraud.csv")
        # Chỉ có 2 mẫu fraud trong CSV nhưng loadtest yêu cầu total=100 (n_fraud=10)
        _write_sample_csv(csv_path, n_fraud=2, n_legit=120)

        lt_rows = build_rows("loadtest", csv_path, total=100, seed=42)
        assert len(lt_rows) == 100
        assert sum(1 for r in lt_rows if r["Class"] == 1) == 10
        assert sum(1 for r in lt_rows if r["Class"] == 0) == 90

        demo_rows = build_rows("demo", csv_path, total=100, seed=42)
        assert len(demo_rows) == 100
        assert sum(1 for r in demo_rows if r["is_synthetic_zeroday"]) == 10
        assert sum(1 for r in demo_rows if not r["is_synthetic_zeroday"] and r["Class"] == 1) == 15


def test_generate_synthetic_zeroday_properties_and_dirty_inputs():
    base = {f"V{i}": 0.25 for i in range(1, 29)}
    base.update({"Time": 100.0, "Amount": 50.0, "Class": 0})
    dirty = dict(base)
    dirty.update({"V20": float("nan"), "V21": None, "V22": "bad", "V23": True, "Amount": float("inf")})
    bad_class = dict(base, Class=None)
    fraud_row = dict(base, Class=1)

    # n > len(candidates) + lọc bỏ fraud/Class=None + chịu giá trị bẩn
    out = generate_synthetic_zeroday([base, dirty, bad_class, fraud_row], n=5, seed=42)
    assert len(out) == 5
    for r in out:
        assert r["Class"] == 1 and r["is_synthetic_zeroday"] is True
        assert 0.0 < r["Amount"] <= 15000.0
        for c in RF_CORE_COLS:
            assert r[c] == 0.25
        for c in ZERODAY_PERTURB_COLS:
            assert math.isfinite(r[c]) and abs(r[c]) >= 4.5
        json.dumps(r, allow_nan=False)

    assert generate_synthetic_zeroday([], n=5) == []
    assert generate_synthetic_zeroday([base], n=0) == []


def test_parse_args_and_loadtest_rate_validation():
    args = parse_args(["--mode", "loadtest", "--total", "500", "--delay", "0.01"])
    assert args.mode == "loadtest" and args.total == 500 and args.delay == 0.01 and args.rates is None
    assert resolve_loadtest_rates(args.rates, delay=args.delay) == [("100", 0.01)]
    assert resolve_loadtest_rates(None, delay=0.0) == [("max", 0.0)]
    assert [lbl for lbl, _ in resolve_loadtest_rates(None, delay=None)] == ["50", "200", "500", "max"]
    assert resolve_loadtest_rates(["200", "MAX"]) == [("200", 0.005), ("max", 0.0)]

    for bad in (["0"], ["-10"], ["abc"], ["inf"], ["nan"], []):
        try:
            resolve_loadtest_rates(bad)
            raise AssertionError(f"Expected ValueError for rates={bad}")
        except ValueError:
            pass


def test_percentile_helper():
    assert compute_percentile([], 95) == 0.0
    assert compute_percentile([10.0], 99) == 10.0
    assert compute_percentile([1.0, 2.0, 3.0, 4.0, 5.0], 50) == 3.0


if __name__ == "__main__":
    test_reservoir_sampling_and_demo_rows()
    test_build_rows_modes_and_payload_contract()
    test_build_rows_tops_up_when_csv_has_fewer_frauds()
    test_generate_synthetic_zeroday_properties_and_dirty_inputs()
    test_parse_args_and_loadtest_rate_validation()
    test_percentile_helper()
    print("test_producer.py: ALL PASSED")
