from pathlib import Path

import numpy as np
import pandas as pd

from hybrid_scorer import FEATURE_COLS, HybridScorer

ROOT = Path(__file__).resolve().parents[2]
MODEL_PATH = str(ROOT / "models" / "isolation_forest.joblib")
THRESHOLD_PATH = str(ROOT / "models" / "threshold.json")


def test_score_batch_list_and_dataframe_match():
    scorer = HybridScorer(MODEL_PATH, THRESHOLD_PATH)
    df = pd.read_csv(ROOT / "dataset" / "test_stream.csv", nrows=10)
    rows = df[FEATURE_COLS].to_dict(orient="records")

    scores_df = scorer.score_anomaly_batch(df)
    scores_list = scorer.score_anomaly_batch(rows)

    assert scores_df.shape == (10,)
    assert np.allclose(scores_df, scores_list)
    assert np.all(np.isfinite(scores_list))
    assert np.all((scores_list > 0.0) & (scores_list <= 1.0))


def test_score_batch_empty_and_missing_values():
    scorer = HybridScorer(MODEL_PATH, THRESHOLD_PATH)
    assert scorer.score_anomaly_batch([]).size == 0

    dirty_row = {c: None for c in FEATURE_COLS}
    dirty_row["Amount"] = float("nan")
    scores = scorer.score_anomaly_batch([dirty_row])
    assert scores.shape == (1,) and np.isfinite(scores[0])


def test_classify_three_risk_tiers():
    scorer = HybridScorer(MODEL_PATH, THRESHOLD_PATH)

    # 1. HIGH (RF vượt ngưỡng)
    high = scorer.classify(scorer.threshold + 0.1, 0.2)
    assert high == {
        "prediction": 1,
        "is_anomaly": False,
        "risk_tier": "HIGH",
        "status": "FRAUD",
        "recommended_action": "BLOCK_CARD",
    }

    # 2. MEDIUM_ZERODAY (RF bỏ sót nhưng IF bắt được)
    zd = scorer.classify(0.1, scorer.anomaly_threshold + 0.05)
    assert zd == {
        "prediction": 0,
        "is_anomaly": True,
        "risk_tier": "MEDIUM_ZERODAY",
        "status": "SUSPICIOUS_ZERODAY",
        "recommended_action": "SEND_OTP",
    }

    # 3. LOW (cả 2 dưới ngưỡng)
    low = scorer.classify(0.05, 0.35)
    assert low == {
        "prediction": 0,
        "is_anomaly": False,
        "risk_tier": "LOW",
        "status": "LEGIT",
        "recommended_action": "ALLOW",
    }


if __name__ == "__main__":
    test_score_batch_list_and_dataframe_match()
    test_score_batch_empty_and_missing_values()
    test_classify_three_risk_tiers()
    print("test_hybrid_scorer.py: ALL PASSED")