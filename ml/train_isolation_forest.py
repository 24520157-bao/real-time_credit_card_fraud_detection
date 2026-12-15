"""Huấn luyện mô hình không giám sát Isolation Forest phát hiện Zero-day Fraud.

Chạy từ thư mục gốc của repo:
    python -m src.training.train_isolation_forest
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

# Đúng 29 đặc trưng khớp với models/fraud_rf_v2 (KHÔNG dùng Time)
FEATURE_COLS = [f"V{i}" for i in range(1, 29)] + ["Amount"]
KEY_COLS = ["Time", "Amount", "V1", "V2", "V3", "Class"]
MODEL_VERSION = "hybrid_v3"

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def compute_anomaly_scores(pipe: Pipeline, X: np.ndarray) -> np.ndarray:
    """Tính điểm bất thường trong khoảng (0, 1]; điểm càng cao càng bất thường."""
    scaler = pipe.named_steps["scaler"]
    clf = pipe.named_steps["iforest"]
    return -clf.score_samples(scaler.transform(X))


def remove_test_leakage(credit_df: pd.DataFrame, test_df: pd.DataFrame) -> pd.DataFrame:
    """Loại toàn bộ dòng trùng với test_stream.csv để chống rò rỉ dữ liệu."""
    credit = credit_df.copy()
    test = test_df.copy()

    # Đồng nhất kiểu dữ liệu các cột khóa trước khi merge
    for col in KEY_COLS:
        if col == "Class":
            credit[col] = credit[col].astype(int)
            test[col] = test[col].astype(int)
        else:
            credit[col] = credit[col].astype(float)
            test[col] = test[col].astype(float)

    # drop_duplicates trên test_keys để tránh nhân bản dòng khi creditcard.csv có dòng trùng
    test_keys = test[KEY_COLS].drop_duplicates()

    merged = credit.merge(test_keys, on=KEY_COLS, how="left", indicator=True)
    train_pool = merged[merged["_merge"] == "left_only"].drop(columns=["_merge"]).reset_index(drop=True)

    removed = len(credit) - len(train_pool)
    print(f"[Data] Tổng creditcard.csv : {len(credit):,} dòng")
    print(f"[Data] Tổng test_stream.csv: {len(test):,} dòng (khóa duy nhất: {len(test_keys):,})")
    print(f"[Data] Đã loại (trùng test): {removed:,} dòng")
    print(f"[Data] Tập train sạch còn  : {len(train_pool):,} dòng")

    if removed == 0:
        raise RuntimeError(
            "Không loại được dòng nào khi đối chiếu test_stream.csv! "
            "Kiểm tra lại file dataset/creditcard.csv và dataset/test_stream.csv."
        )
    return train_pool


def train_and_save(
    creditcard_path: Path,
    test_stream_path: Path,
    model_out: Path,
    threshold_path: Path,
    selected_percentile: float = 99.5,
) -> None:
    if not creditcard_path.exists():
        raise FileNotFoundError(
            f"Không tìm thấy {creditcard_path}. Hãy tải từ Google Drive IE212/dataset/."
        )
    if not test_stream_path.exists():
        raise FileNotFoundError(
            f"Không tìm thấy {test_stream_path}. Hãy tải từ Google Drive IE212/dataset/."
        )
    if not threshold_path.exists():
        raise FileNotFoundError(f"Không tìm thấy {threshold_path}.")

    # 1. Đọc dữ liệu và chống Data Leakage
    credit_df = pd.read_csv(creditcard_path)
    test_df = pd.read_csv(test_stream_path)
    train_pool = remove_test_leakage(credit_df, test_df)

    # 2. Chia phân tầng 85% fit_df / 15% val_df
    fit_df, val_df = train_test_split(
        train_pool,
        test_size=0.15,
        stratify=train_pool["Class"],
        random_state=42,
    )
    print(
        f"[Split] fit_df: {len(fit_df):,} dòng (Fraud: {(fit_df['Class'] == 1).sum()}) | "
        f"val_df: {len(val_df):,} dòng (Fraud: {(val_df['Class'] == 1).sum()})"
    )

    # 3. Chỉ lấy giao dịch bình thường (Class == 0) để huấn luyện Isolation Forest
    # Dùng numpy array để đồng nhất với HybridScorer.score_anomaly_batch (tránh warning feature names)
    fit_normal = fit_df.loc[fit_df["Class"] == 0, FEATURE_COLS].fillna(0.0).to_numpy(dtype=float)
    print(f"[Train] Bắt đầu huấn luyện IsolationForest trên {len(fit_normal):,} giao dịch bình thường...")

    pipe = Pipeline([
        ("scaler", StandardScaler()),
        (
            "iforest",
            IsolationForest(
                n_estimators=200,
                max_samples=256,
                contamination="auto",
                random_state=42,
                n_jobs=-1,
            ),
        ),
    ])
    pipe.fit(fit_normal)
    print("[Train] Huấn luyện hoàn tất!")

    # 4. Chọn ngưỡng anomaly_threshold trên tập Validation
    val_normal_X = val_df.loc[val_df["Class"] == 0, FEATURE_COLS].fillna(0.0).to_numpy(dtype=float)
    val_fraud_X = val_df.loc[val_df["Class"] == 1, FEATURE_COLS].fillna(0.0).to_numpy(dtype=float)

    val_normal_scores = compute_anomaly_scores(pipe, val_normal_X)
    val_fraud_scores = compute_anomaly_scores(pipe, val_fraud_X)

    print("\n=== BẢNG CHỌN NGƯỠNG ANOMALY_THRESHOLD TRÊN TẬP VALIDATION ===")
    print(f"{'Phân vị':>10} | {'Ngưỡng':>10} | {'Val FPR (%)':>12} | {'Normal FP':>10} | {'Fraud Recall (%)':>16} | {'Fraud TP':>10}")
    print("-" * 82)
    thresholds_by_pct: dict[float, float] = {}
    for pct in (99.0, 99.5, 99.8):
        thr = float(np.percentile(val_normal_scores, pct))
        thresholds_by_pct[pct] = thr
        fp = int((val_normal_scores >= thr).sum())
        fpr = fp / len(val_normal_scores) * 100.0
        tp = int((val_fraud_scores >= thr).sum())
        recall = tp / len(val_fraud_scores) * 100.0 if len(val_fraud_scores) else 0.0
        marker = " <-- CHỌN" if pct == selected_percentile else ""
        print(
            f"{pct:>9.1f}% | {thr:>10.6f} | {fpr:>11.3f}% | {fp:>10,d} | "
            f"{recall:>15.2f}% | {tp:>4d}/{len(val_fraud_scores):<4d}{marker}"
        )

    anomaly_threshold = thresholds_by_pct.get(
        selected_percentile,
        float(np.percentile(val_normal_scores, selected_percentile)),
    )

    # 5. Lưu model .joblib
    model_out.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipe, model_out)
    size_mb = model_out.stat().st_size / (1024 * 1024)
    print(f"\n[Save] Đã lưu model: {model_out} ({size_mb:.2f} MB)")

    # 6. Cập nhật models/threshold.json (GIỮ NGUYÊN khóa 'threshold' cũ)
    with threshold_path.open("r", encoding="utf-8") as f:
        existing_cfg = json.load(f)

    if "threshold" not in existing_cfg:
        raise KeyError(f"File {threshold_path} thiếu khóa 'threshold' gốc!")

    updated_cfg = {
        "threshold": float(existing_cfg["threshold"]),
        "anomaly_threshold": anomaly_threshold,
        "model_version": MODEL_VERSION,
        "features": FEATURE_COLS,
    }
    with threshold_path.open("w", encoding="utf-8") as f:
        json.dump(updated_cfg, f, indent=2)
        f.write("\n")

    print(f"[Save] Đã cập nhật: {threshold_path}")
    print(json.dumps(updated_cfg, indent=2))
    print(
        f"\n[Env] Ghi chú phiên bản để gửi TV2/TV3: "
        f"Python={platform.python_version()}, "
        f"scikit-learn={sklearn.__version__}, "
        f"joblib={joblib.__version__}, "
        f"numpy={np.__version__}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train Isolation Forest for Zero-day Fraud Detection")
    parser.add_argument(
        "--creditcard",
        type=Path,
        default=PROJECT_ROOT / "dataset" / "creditcard.csv",
        help="Đường dẫn tới dataset/creditcard.csv",
    )
    parser.add_argument(
        "--test-stream",
        type=Path,
        default=PROJECT_ROOT / "dataset" / "test_stream.csv",
        help="Đường dẫn tới dataset/test_stream.csv",
    )
    parser.add_argument(
        "--model-out",
        type=Path,
        default=PROJECT_ROOT / "models" / "isolation_forest.joblib",
        help="Đường dẫn xuất file Isolation Forest",
    )
    parser.add_argument(
        "--threshold-path",
        type=Path,
        default=PROJECT_ROOT / "models" / "threshold.json",
        help="Đường dẫn tới models/threshold.json",
    )
    parser.add_argument(
        "--percentile",
        type=float,
        default=99.5,
        help="Phân vị trên tập Validation bình thường để chọn anomaly_threshold (mặc định: 99.5)",
    )
    return parser.parse_args()


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    args = parse_args()
    train_and_save(
        creditcard_path=args.creditcard,
        test_stream_path=args.test_stream,
        model_out=args.model_out,
        threshold_path=args.threshold_path,
        selected_percentile=args.percentile,
    )


if __name__ == "__main__":
    main()