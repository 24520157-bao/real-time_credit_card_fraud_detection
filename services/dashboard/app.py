import os
import sys

import certifi
import pandas as pd
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError


def mongo_client_kwargs(uri: str) -> dict:
    """Only pass tlsCAFile when URI explicitly uses Atlas SRV or TLS/SSL."""
    lower = uri.lower()
    if lower.startswith("mongodb+srv://") or "tls=true" in lower or "ssl=true" in lower:
        return {"tlsCAFile": certifi.where()}
    return {}


def is_db_reset_allowed(value: str | None) -> bool:
    return (value or "").strip().lower() == "true"


def build_match(run_id: str, model_version: str) -> dict:
    match = {}
    if run_id and run_id.strip():
        match["run_id"] = run_id.strip()
    if model_version and model_version != "Tất cả":
        match["model_version"] = model_version
    return match


def compute_metrics(a: dict) -> dict:
    tp = int(a.get("tp") or 0)
    fp = int(a.get("fp") or 0)
    fn = int(a.get("fn") or 0)
    tn = int(a.get("tn") or 0)
    total = int(a.get("total") or 0)
    labeled_flagged = tp + fp
    flagged = int(a["flagged"]) if a.get("flagged") is not None else labeled_flagged
    avg_lat = a.get("avg_latency")
    flagged_amt = a.get("flagged_amount")
    return {
        "total": total,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "flagged": flagged,
        "precision": (tp / labeled_flagged * 100.0) if labeled_flagged else 0.0,
        "recall": (tp / (tp + fn) * 100.0) if (tp + fn) else 0.0,
        "avg_latency": 0.0 if avg_lat is None else float(avg_lat),
        "flagged_amount": 0.0 if flagged_amt is None else float(flagged_amt),
    }


@st.cache_resource
def get_col():
    uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    db_name = os.getenv("MONGO_DB_NAME", "fraud_detection_db")
    col_name = os.getenv("MONGO_COLLECTION_NAME", "transactions_log")
    client = MongoClient(uri, serverSelectionTimeoutMS=5000, **mongo_client_kwargs(uri))
    col = client[db_name][col_name]
    try:
        col.create_index([("processed_at", -1)])
    except PyMongoError as exc:
        print(f"[dashboard] Index creation skipped: {exc}", file=sys.stderr)
    return col


def _cnt(cond):
    return {"$sum": {"$cond": [cond, 1, 0]}}


def main():
    st.set_page_config(
        page_title="Real-Time Credit Card Fraud Detection",
        page_icon="🛡️",
        layout="wide",
    )

    col = get_col()
    st.title("🛡️ Hệ thống Phát hiện Gian lận Thẻ Tín dụng Thời gian thực")
    st.caption("Kafka (KRaft) → Spark Structured Streaming → MongoDB → Streamlit")

    auto_refresh = st.sidebar.checkbox("🔄 Tự động cập nhật (2 giây/lần)", value=True)
    run_id = st.sidebar.text_input("Lọc theo run_id (để trống = tất cả)")

    try:
        distinct_models = [v for v in col.distinct("model_version") if v]
    except PyMongoError as exc:
        st.error(f"Không kết nối được MongoDB: {exc}")
        return

    model_version = st.sidebar.selectbox(
        "Lọc theo model_version", ["Tất cả"] + sorted(distinct_models)
    )

    if is_db_reset_allowed(os.getenv("ALLOW_DB_RESET")):
        confirm = st.sidebar.checkbox("Xác nhận xóa toàn bộ dữ liệu DB")
        if st.sidebar.button("🗑️ Xóa dữ liệu cũ để Demo lại", disabled=not confirm):
            try:
                col.delete_many({})
                st.sidebar.success("Đã làm sạch database!")
            except PyMongoError as exc:
                st.sidebar.error(f"Không xóa được database: {exc}")

    match = build_match(run_id, model_version)

    @st.fragment(run_every=2 if auto_refresh else None)
    def render_dashboard():
        pred1 = {"$eq": ["$prediction", 1]}
        act1 = {"$eq": ["$actual_class", 1]}
        try:
            agg = list(
                col.aggregate(
                    [
                        {"$match": match},
                        {
                            "$group": {
                                "_id": None,
                                "total": {"$sum": 1},
                                "flagged": _cnt(pred1),
                                "tp": _cnt({"$and": [act1, pred1]}),
                                "fp": _cnt({"$and": [{"$eq": ["$actual_class", 0]}, pred1]}),
                                "fn": _cnt({"$and": [act1, {"$eq": ["$prediction", 0]}]}),
                                "tn": _cnt(
                                    {
                                        "$and": [
                                            {"$eq": ["$actual_class", 0]},
                                            {"$eq": ["$prediction", 0]},
                                        ]
                                    }
                                ),
                                "avg_latency": {"$avg": "$latency_ms"},
                                "flagged_amount": {"$sum": {"$cond": [pred1, "$Amount", 0]}},
                            }
                        },
                    ]
                )
            )
            recent_docs = (
                list(col.find(match, {"_id": 0}).sort("processed_at", -1).limit(200))
                if agg
                else []
            )
        except PyMongoError as exc:
            st.error(f"Lỗi truy vấn MongoDB: {exc}")
            return

        if not agg:
            st.info("⏳ Đang chờ dữ liệu giao dịch từ luồng Kafka & Spark Streaming...")
            return

        m = compute_metrics(agg[0])
        c = st.columns(6)
        c[0].metric("Tổng giao dịch đã quét", f"{m['total']:,}")
        c[1].metric("🚨 Giao dịch bị gắn cờ", f"{m['flagged']:,}")
        c[2].metric("💰 Tổng tiền bị gắn cờ", f"${m['flagged_amount']:,.2f}")
        c[3].metric("⚡ Độ trễ TB", f"{m['avg_latency']:.0f} ms")
        c[4].metric("🎯 Precision", f"{m['precision']:.1f}%")
        c[5].metric("🎯 Recall", f"{m['recall']:.1f}%")
        st.caption(
            "Lưu ý: tỷ lệ gian lận trong luồng demo cao hơn thực tế (~0,17%) nên Precision/Recall ở đây chỉ mang tính minh hoạ."
        )
        st.divider()
        # TODO(TEAM-HYBRID): Thêm bảng đối chiếu song song rf_v2 vs hybrid_v3 ở Chặng 4.

        recent = pd.DataFrame(recent_docs)
        if recent.empty:
            st.info("⏳ Chưa có giao dịch hiển thị...")
            return

        left, right = st.columns([1.2, 1])
        with left:
            st.subheader("🚨 Cảnh báo gần nhất")
            fr = recent[recent["status"] == "FRAUD"] if "status" in recent.columns else pd.DataFrame()
            alert_cols = [
                k
                for k in ["transaction_id", "model_version", "Amount", "fraud_score", "actual_class"]
                if k in fr.columns
            ]
            if len(fr) and alert_cols:
                st.dataframe(
                    fr[alert_cols].head(15), use_container_width=True, hide_index=True
                )
            else:
                st.success("Chưa có cảnh báo trong 200 giao dịch gần nhất.")

        with right:
            st.subheader("🧮 Confusion matrix (toàn bộ)")
            st.table(
                pd.DataFrame(
                    [[m["tn"], m["fp"]], [m["fn"], m["tp"]]],
                    index=["Thực: LEGIT", "Thực: FRAUD"],
                    columns=["Dự đoán: LEGIT", "Dự đoán: FRAUD"],
                )
            )
            st.subheader("⏱️ Độ trễ 50 giao dịch gần nhất (ms)")
            if "latency_ms" in recent.columns:
                lat = recent["latency_ms"].dropna()
                if not lat.empty:
                    st.line_chart(lat.head(50)[::-1].reset_index(drop=True))
                    st.caption(f"p95 (200 gần nhất): {lat.quantile(0.95):.0f} ms")

        st.subheader("📋 Nhật ký 20 giao dịch gần nhất")
        log_cols = [
            k
            for k in [
                "transaction_id",
                "model_version",
                "Amount",
                "fraud_score",
                "status",
                "actual_class",
                "latency_ms",
            ]
            if k in recent.columns
        ]
        view = recent[log_cols].head(20)
        if "status" in view.columns:
            def hl(row):
                return [
                    "background-color:#ffcccc;color:#900;font-weight:bold"
                    if row.status == "FRAUD"
                    else ""
                    for _ in row
                ]

            st.dataframe(view.style.apply(hl, axis=1), use_container_width=True, hide_index=True)
        else:
            st.dataframe(view, use_container_width=True, hide_index=True)

    render_dashboard()


if __name__ == "__main__":
    main()
