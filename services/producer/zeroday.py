"""Sinh mẫu gian lận kiểu mới (Synthetic Zero-day Fraud) thuần Python.

Dùng chung cho:
- services/producer/app.py (không cần pandas/numpy để giữ image Producer gọn nhẹ)
- ml/evaluate_hybrid.py (đánh giá so sánh RF thuần vs Hybrid RF + Isolation Forest)
"""

from __future__ import annotations

import math
import random

# Giữ nguyên các chiều RF hay chia nhất (V1, V3, V4, V7, V9, V10, V11, V12, V14, V16, V17),
# chỉ làm lệch 17 chiều còn lại để mô phỏng kiểu tấn công mới (Zero-day) chưa từng xuất hiện.
ZERODAY_PERTURB_COLS = [
    "V2", "V5", "V6", "V8", "V13", "V15",
    "V18", "V19", "V20", "V21", "V22", "V23", "V24", "V25", "V26", "V27", "V28",
]
MEDIAN_AMOUNT = 22.0


def _finite(val, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def _is_normal_row(row: dict) -> bool:
    raw = row.get("Class", 0)
    if raw is None or isinstance(raw, bool):
        return False
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return False
    return math.isfinite(val) and int(val) == 0


def generate_synthetic_zeroday(
    normal_rows: list[dict],
    n: int = 10,
    seed: int = 42,
) -> list[dict]:
    """Sinh n giao dịch Zero-day giả lập từ danh sách giao dịch bình thường (Class == 0).

    - Mỗi bản ghi đầu ra có `Class = 1` và `is_synthetic_zeroday = True`.
    - Mọi giá trị số đều đảm bảo hữu hạn (không NaN/Infinity).
    """
    candidates = [r for r in normal_rows if _is_normal_row(r)]
    if not candidates or n <= 0:
        return []

    rng = random.Random(seed)
    if n <= len(candidates):
        picked = rng.sample(candidates, n)
    else:
        picked = [rng.choice(candidates) for _ in range(n)]

    synthetic: list[dict] = []
    for base in picked:
        row = dict(base)
        for col in ZERODAY_PERTURB_COLS:
            val = _finite(row.get(col, 0.0))
            sign = -1.0 if val >= 0 else 1.0
            shift = rng.uniform(4.5, 8.5)
            row[col] = round(sign * (abs(val) + shift), 6)

        base_amt = max(_finite(row.get("Amount", MEDIAN_AMOUNT)), MEDIAN_AMOUNT)
        # Đẩy Amount tăng đột biến 15-30x mức trung vị (giới hạn trần thực tế <= 15,000)
        row["Amount"] = round(min(base_amt * rng.uniform(15.0, 30.0), 15000.0), 2)
        row["Class"] = 1
        row["is_synthetic_zeroday"] = True
        synthetic.append(row)

    return synthetic
