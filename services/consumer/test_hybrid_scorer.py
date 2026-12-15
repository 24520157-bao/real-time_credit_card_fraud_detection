import os
from pathlib import Path

import numpy as np

try:
    import pandas as pd
except ImportError:
    pd = None

from hybrid_scorer import FEATURE_COLS, HybridScorer


def _resolve_path(env_key: str, app_name: str, repo_rel: str) -> str:
    env_val = os.getenv(env_key)
    if env_val:
        return env_val
    here = Path(__file__).resolve()
    candidates = [here.parent / app_name, here.parent / repo_rel]
    if len(here.parents) > 2:
        candidates.insert(0, here.parents[2] / repo_rel)
    for path in candidates:
        if path.exists():
            return str(path)
    return str(candidates[0])


MODEL_PATH = _resolve_path("MODEL_IF_PATH", "isolation_forest.joblib", "models/isolation_forest.joblib")
THRESHOLD_PATH = _resolve_path("THRESHOLD_PATH", "threshold.json", "models/threshold.json")


def test_score_batch_list_and_dataframe_match():
    scorer = HybridScorer(MODEL_PATH, THRESHOLD_PATH)
    rng = np.random.default_rng(42)
    X = rng.normal(0.0, 1.0, size=(10, len(FEATURE_COLS)))
    X[:, -1] = np.abs(X[:, -1]) * 100.0
    rows = [dict(zip(FEATURE_COLS, row.tolist())) for row in X]

    scores_list = scorer.score_anomaly_batch(rows)
    assert scores_list.shape == (10,)
    assert np.all(np.isfinite(scores_list))
    assert np.all((scores_list > 0.0) & (scores_list <= 1.0))

    if pd is not None:
        df = pd.DataFrame(rows)
        scores_df = scorer.score_anomaly_batch(df)
        assert scores_df.shape == (10,)
        assert np.allclose(scores_df, scores_list)


def test_score_batch_empty_and_dirty_values():
    scorer = HybridScorer(MODEL_PATH, THRESHOLD_PATH)
    assert scorer.score_anomaly_batch([]).size == 0

    zero_row = {c: 0.0 for c in FEATURE_COLS}
    dirty_row = {c: None for c in FEATURE_COLS}
    dirty_row.update({
        "V1": float("nan"),
        "V2": float("inf"),
        "V3": float("-inf"),
        "V4": "",
        "V5": "not-a-number",
        "V6": True,
        "Amount": False,
    })
    scores = scorer.score_anomaly_batch([dirty_row, zero_row])
    assert scores.shape == (2,)
    assert np.all(np.isfinite(scores))
    assert np.all((scores > 0.0) & (scores <= 1.0))
    assert np.isclose(scores[0], scores[1])


def test_classify_three_risk_tiers():
    scorer = HybridScorer(MODEL_PATH, THRESHOLD_PATH)

    # 1. HIGH (RF vượt ngưỡng, IF dưới ngưỡng)
    high = scorer.classify(scorer.threshold + 0.1, 0.2)
    assert high == {
        "prediction": 1,
        "is_anomaly": False,
        "risk_tier": "HIGH",
        "status": "FRAUD",
        "recommended_action": "BLOCK_CARD",
    }

    # 2. HIGH + is_anomaly=True (cả RF và IF cùng vượt ngưỡng -> ưu tiên HIGH)
    both = scorer.classify(scorer.threshold + 0.1, scorer.anomaly_threshold + 0.05)
    assert both == {
        "prediction": 1,
        "is_anomaly": True,
        "risk_tier": "HIGH",
        "status": "FRAUD",
        "recommended_action": "BLOCK_CARD",
    }

    # 3. MEDIUM_ZERODAY (RF bỏ sót nhưng IF bắt được)
    zd = scorer.classify(0.1, scorer.anomaly_threshold + 0.05)
    assert zd == {
        "prediction": 0,
        "is_anomaly": True,
        "risk_tier": "MEDIUM_ZERODAY",
        "status": "SUSPICIOUS_ZERODAY",
        "recommended_action": "SEND_OTP",
    }

    # 4. LOW (cả 2 dưới ngưỡng)
    low = scorer.classify(0.05, 0.35)
    assert low == {
        "prediction": 0,
        "is_anomaly": False,
        "risk_tier": "LOW",
        "status": "LEGIT",
        "recommended_action": "ALLOW",
    }

    # 5. Biên đúng bằng ngưỡng (==)
    at_rf = scorer.classify(scorer.threshold, 0.0)
    assert at_rf["risk_tier"] == "HIGH" and at_rf["prediction"] == 1 and not at_rf["is_anomaly"]

    at_if = scorer.classify(0.0, scorer.anomaly_threshold)
    assert at_if["risk_tier"] == "MEDIUM_ZERODAY" and at_if["prediction"] == 0 and at_if["is_anomaly"]

    at_both = scorer.classify(scorer.threshold, scorer.anomaly_threshold)
    assert at_both["risk_tier"] == "HIGH" and at_both["prediction"] == 1 and at_both["is_anomaly"]


if __name__ == "__main__":
    test_score_batch_list_and_dataframe_match()
    test_score_batch_empty_and_dirty_values()
    test_classify_three_risk_tiers()
    print("test_hybrid_scorer.py: ALL PASSED")