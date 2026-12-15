"""Đánh giá so sánh RF thuần (rf_v2) vs Hybrid (RF + Isolation Forest / hybrid_v3).

Chạy từ thư mục gốc repo:
    python -m ml.evaluate_hybrid
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from services.consumer.hybrid_scorer import FEATURE_COLS, HybridScorer
from services.producer.zeroday import generate_synthetic_zeroday


def _build_spark():
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("IE212-Evaluate-Hybrid")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        # Tránh lỗi ChecksumException (.crc) khi checkout models/ trên Windows Git
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _score_rf(spark, rf_model, df: pd.DataFrame) -> np.ndarray:
    """Chạy Spark PipelineModel fraud_rf_v2 và trả về mảng fraud_score theo đúng thứ tự dòng."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

    cols = ["_row_idx"] + FEATURE_COLS
    schema = StructType(
        [StructField("_row_idx", IntegerType(), False)]
        + [StructField(c, DoubleType(), False) for c in FEATURE_COLS]
    )
    pdf = df[FEATURE_COLS].fillna(0.0).astype(float).copy()
    pdf.insert(0, "_row_idx", np.arange(len(pdf), dtype=int))

    sdf = spark.createDataFrame(pdf[cols], schema=schema)
    scored = (
        rf_model.transform(sdf)
        .select("_row_idx", vector_to_array("probability")[1].alias("fraud_score"))
        .orderBy("_row_idx")
    )
    rows = scored.collect()
    return np.array([float(r["fraud_score"]) for r in rows], dtype=float)


def _plot_comparison(
    out_path: Path,
    rf_known_recall: float,
    hyb_known_recall: float,
    rf_zd_rate: float,
    hyb_zd_rate: float,
    test_df: pd.DataFrame,
    test_rf: np.ndarray,
    test_if: np.ndarray,
    zd_rf: np.ndarray,
    zd_if: np.ndarray,
    threshold: float,
    anomaly_threshold: float,
) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.8), dpi=160)

    # --- Hình trái: Biểu đồ cột so sánh Detection Rate ---
    categories = ["Known Fraud\n(test_stream.csv)", "Synthetic Zero-day\n(Unseen Attack)"]
    rf_vals = [rf_known_recall, rf_zd_rate]
    hyb_vals = [hyb_known_recall, hyb_zd_rate]

    x = np.arange(len(categories))
    width = 0.34
    bars_rf = ax1.bar(x - width / 2, rf_vals, width, label="RF thuần (rf_v2)", color="#3498DB", edgecolor="#1F618D")
    bars_hyb = ax1.bar(
        x + width / 2,
        hyb_vals,
        width,
        label="Hybrid RF + IF (hybrid_v3)",
        color="#E67E22",
        edgecolor="#A04000",
    )

    ax1.set_ylabel("Detection Rate / Recall (%)", fontsize=11)
    ax1.set_title("So sánh tỷ lệ phát hiện: RF thuần vs Hybrid", fontsize=12, fontweight="bold", pad=12)
    ax1.set_xticks(x)
    ax1.set_xticklabels(categories, fontsize=10.5)
    ax1.set_ylim(0, 122)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    ax1.legend(loc="upper left", frameon=True)

    for bars in (bars_rf, bars_hyb):
        for bar in bars:
            h = bar.get_height()
            ax1.annotate(
                f"{h:.1f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 4),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=10,
                fontweight="bold",
            )

    # --- Hình phải: Scatter 2D (fraud_score vs anomaly_score) ---
    is_fraud = test_df["Class"].to_numpy() == 1
    normal_idx = np.flatnonzero(~is_fraud)
    rng = np.random.default_rng(42)
    sample_normal = rng.choice(normal_idx, size=min(2500, len(normal_idx)), replace=False)

    # Tô nền vùng MEDIUM_ZERODAY (góc trên bên trái)
    y_max = max(float(test_if.max()), float(zd_if.max()), anomaly_threshold + 0.1) + 0.04
    y_min = min(float(test_if.min()), float(zd_if.min()), 0.30) - 0.02
    ax2.axvspan(0.0, threshold, ymin=(anomaly_threshold - y_min) / (y_max - y_min), ymax=1.0, color="#FAD7A0", alpha=0.35)

    ax2.scatter(
        test_rf[sample_normal],
        test_if[sample_normal],
        c="#2ECC71",
        alpha=0.28,
        s=14,
        label=f"Normal (mẫu {len(sample_normal):,})",
        edgecolors="none",
    )
    ax2.scatter(
        test_rf[is_fraud],
        test_if[is_fraud],
        c="#E74C3C",
        alpha=0.85,
        s=34,
        marker="o",
        edgecolors="#7B241C",
        linewidths=0.5,
        label=f"Known Fraud ({int(is_fraud.sum())})",
    )
    ax2.scatter(
        zd_rf,
        zd_if,
        c="#F39C12",
        alpha=0.92,
        s=48,
        marker="^",
        edgecolors="#7E5109",
        linewidths=0.6,
        label=f"Zero-day Fraud ({len(zd_rf)})",
    )

    ax2.axvline(threshold, color="#C0392B", linestyle="--", linewidth=1.4, label=f"RF threshold = {threshold:.3f}")
    ax2.axhline(
        anomaly_threshold,
        color="#D35400",
        linestyle="--",
        linewidth=1.4,
        label=f"IF threshold = {anomaly_threshold:.3f}",
    )

    ax2.text(
        threshold * 0.48,
        y_max - (y_max - anomaly_threshold) * 0.18,
        "MEDIUM_ZERODAY\n(RF bỏ sót → IF bắt\nĐề xuất: SEND_OTP)",
        ha="center",
        va="top",
        fontsize=8.8,
        fontweight="bold",
        color="#935116",
        bbox={"boxstyle": "round,pad=0.3", "facecolor": "#FEF5E7", "edgecolor": "#E67E22", "alpha": 0.9},
    )

    ax2.set_xlim(-0.02, 1.02)
    ax2.set_ylim(y_min, y_max)
    ax2.set_xlabel("Random Forest fraud_score (Supervised)", fontsize=11)
    ax2.set_ylabel("Isolation Forest anomaly_score (Unsupervised)", fontsize=11)
    ax2.set_title("Phân bố 2 chiều & Vùng phát hiện Zero-day", fontsize=12, fontweight="bold", pad=12)
    ax2.grid(linestyle=":", alpha=0.45)
    ax2.legend(loc="lower right", fontsize=8.5, frameon=True)

    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=160)
    plt.close(fig)


def evaluate(
    test_stream_path: Path,
    rf_model_path: Path,
    if_model_path: Path,
    threshold_path: Path,
    out_chart: Path,
    n_zeroday: int = 100,
    seed: int = 42,
) -> None:
    from pyspark.ml import PipelineModel

    if n_zeroday <= 0:
        raise ValueError(f"--n-zeroday must be > 0 (got {n_zeroday})")

    test_df = pd.read_csv(test_stream_path)
    scorer = HybridScorer(str(if_model_path), str(threshold_path))

    # Sinh mẫu Zero-day từ tập Normal trong test_stream.csv bằng hàm dùng chung với Producer
    normal_rows = test_df.loc[test_df["Class"] == 0, FEATURE_COLS + ["Time", "Class"]].to_dict(orient="records")
    zeroday_rows = generate_synthetic_zeroday(normal_rows, n=n_zeroday, seed=seed)
    zeroday_df = pd.DataFrame(zeroday_rows)
    if zeroday_df.empty:
        raise ValueError("Không sinh được mẫu Zero-day nào (tập test thiếu giao dịch Class == 0).")

    print(f"[Eval] test_stream.csv: {len(test_df):,} dòng (Fraud: {int((test_df['Class'] == 1).sum())})")
    print(f"[Eval] Synthetic Zero-day: {len(zeroday_df)} mẫu")
    print(f"[Eval] Thresholds: RF={scorer.threshold:.6f} | IF={scorer.anomaly_threshold:.6f}")

    spark = _build_spark()
    try:
        rf_model = PipelineModel.load(str(rf_model_path))
        test_rf = _score_rf(spark, rf_model, test_df)
        zd_rf = _score_rf(spark, rf_model, zeroday_df)
    finally:
        spark.stop()

    test_if = scorer.score_anomaly_batch(test_df)
    zd_if = scorer.score_anomaly_batch(zeroday_df)

    # --- Phân tích Bài test A (test_stream.csv thật) ---
    y_true = test_df["Class"].to_numpy() == 1
    rf_high = test_rf >= scorer.threshold
    if_anom = test_if >= scorer.anomaly_threshold
    med_zd = (~rf_high) & if_anom
    hyb_flag = rf_high | med_zd

    n_fraud = int(y_true.sum())
    n_normal = int((~y_true).sum())

    rf_tp = int((rf_high & y_true).sum())
    rf_fp = int((rf_high & ~y_true).sum())
    rf_fn = n_fraud - rf_tp

    rescued_fn = int((med_zd & y_true).sum())
    hyb_tp = int((hyb_flag & y_true).sum())
    normal_med_zd = int((med_zd & ~y_true).sum())

    rf_known_recall = rf_tp / n_fraud * 100.0 if n_fraud else 0.0
    hyb_known_recall = hyb_tp / n_fraud * 100.0 if n_fraud else 0.0
    rf_precision = rf_tp / (rf_tp + rf_fp) * 100.0 if (rf_tp + rf_fp) else 0.0
    rf_fpr = rf_fp / n_normal * 100.0 if n_normal else 0.0
    med_zd_normal_rate = normal_med_zd / n_normal * 100.0 if n_normal else 0.0

    # --- Phân tích Bài test B (Synthetic Zero-day) ---
    zd_rf_caught = int((zd_rf >= scorer.threshold).sum())
    zd_if_only = int(((zd_rf < scorer.threshold) & (zd_if >= scorer.anomaly_threshold)).sum())
    zd_hyb_caught = int(((zd_rf >= scorer.threshold) | (zd_if >= scorer.anomaly_threshold)).sum())

    rf_zd_rate = zd_rf_caught / len(zeroday_df) * 100.0 if len(zeroday_df) else 0.0
    hyb_zd_rate = zd_hyb_caught / len(zeroday_df) * 100.0 if len(zeroday_df) else 0.0

    print("\n=== BÀI TEST A: TẬP TEST THẬT (dataset/test_stream.csv) ===")
    print(f"Tổng Normal: {n_normal:,} | Tổng Known Fraud: {n_fraud}")
    print(
        f"RF thuần (HIGH)            : TP={rf_tp}/{n_fraud} (Recall={rf_known_recall:.2f}%) | "
        f"FP={rf_fp} (FPR={rf_fpr:.3f}%) | Precision={rf_precision:.2f}% | FN={rf_fn}"
    )
    print(
        f"Hybrid (HIGH + MED_ZERODAY): TP={hyb_tp}/{n_fraud} (Recall={hyb_known_recall:.2f}%) | "
        f"IF vớt thêm FN: +{rescued_fn} ca"
    )
    print(
        f"Cảnh báo OTP (MED_ZERODAY) trên giao dịch bình thường: "
        f"{normal_med_zd}/{n_normal} ({med_zd_normal_rate:.3f}%)"
    )

    print(f"\n=== BÀI TEST B: TẬP ZERO-DAY GIẢ LẬP ({len(zeroday_df)} mẫu) ===")
    print(f"RF thuần (HIGH)            : {zd_rf_caught}/{len(zeroday_df)} ({rf_zd_rate:.2f}%)")
    print(f"IF bắt riêng (MED_ZERODAY) : {zd_if_only}/{len(zeroday_df)} ({zd_if_only / len(zeroday_df) * 100.0:.2f}%)")
    print(f"Hybrid (HIGH + MED_ZERODAY): {zd_hyb_caught}/{len(zeroday_df)} ({hyb_zd_rate:.2f}%)")

    _plot_comparison(
        out_path=out_chart,
        rf_known_recall=rf_known_recall,
        hyb_known_recall=hyb_known_recall,
        rf_zd_rate=rf_zd_rate,
        hyb_zd_rate=hyb_zd_rate,
        test_df=test_df,
        test_rf=test_rf,
        test_if=test_if,
        zd_rf=zd_rf,
        zd_if=zd_if,
        threshold=scorer.threshold,
        anomaly_threshold=scorer.anomaly_threshold,
    )
    print(f"\n[Save] Đã xuất biểu đồ so sánh: {out_chart}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Evaluate RF-only vs Hybrid (RF + Isolation Forest)")
    parser.add_argument("--test-stream", type=Path, default=PROJECT_ROOT / "dataset" / "test_stream.csv")
    parser.add_argument("--rf-model", type=Path, default=PROJECT_ROOT / "models" / "fraud_rf_v2")
    parser.add_argument("--if-model", type=Path, default=PROJECT_ROOT / "models" / "isolation_forest.joblib")
    parser.add_argument("--threshold-path", type=Path, default=PROJECT_ROOT / "models" / "threshold.json")
    parser.add_argument("--out-chart", type=Path, default=PROJECT_ROOT / "images" / "hybrid_comparison.png")
    parser.add_argument("--n-zeroday", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args()


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    args = parse_args()
    evaluate(
        test_stream_path=args.test_stream,
        rf_model_path=args.rf_model,
        if_model_path=args.if_model,
        threshold_path=args.threshold_path,
        out_chart=args.out_chart,
        n_zeroday=args.n_zeroday,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
