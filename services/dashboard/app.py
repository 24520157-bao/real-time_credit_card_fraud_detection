import json
import math
import os
import sys
import time

import certifi
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

KNOWN_MODELS = ("hybrid_v3", "rf_v2", "fallback_rules")
RISK_TIERS = ("HIGH", "MEDIUM_ZERODAY", "LOW")
TIER_COLORS = {
    "HIGH": "#E74C3C",
    "MEDIUM_ZERODAY": "#F39C12",
    "LOW": "#2ECC71",
}
DEFAULT_RF_THRESHOLD = 0.4698
DEFAULT_IF_THRESHOLD = 0.62


def mongo_client_kwargs(uri: str) -> dict:
    """Only pass tlsCAFile when URI explicitly uses Atlas SRV or TLS/SSL."""
    lower = uri.lower()
    if lower.startswith("mongodb+srv://") or "tls=true" in lower or "ssl=true" in lower:
        return {"tlsCAFile": certifi.where()}
    return {}


def is_db_reset_allowed(value: str | None) -> bool:
    return (value or "").strip().lower() == "true"


def _finite_float(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def load_thresholds(path: str | None = None) -> tuple[float, float, bool]:
    # TODO(TEAM-TV1): Khi TV1 thêm anomaly_threshold vào models/threshold.json, Dashboard tự dùng ngưỡng thật thay cho fallback 0.62.
    target = path or os.getenv("THRESHOLD_PATH", "/app/models/threshold.json")
    rf_th = DEFAULT_RF_THRESHOLD
    if_th = DEFAULT_IF_THRESHOLD
    is_if_fallback = True
    try:
        with open(target, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            parsed_rf = _finite_float(data.get("threshold"))
            if parsed_rf is not None:
                rf_th = parsed_rf
            parsed_if = _finite_float(data.get("anomaly_threshold"))
            if parsed_if is not None:
                if_th = parsed_if
                is_if_fallback = False
    except (OSError, json.JSONDecodeError, TypeError):
        pass
    return rf_th, if_th, is_if_fallback


def normalize_risk_tier(doc: dict) -> str:
    tier = doc.get("risk_tier")
    if tier in RISK_TIERS:
        return tier
    if doc.get("status") == "FRAUD" or doc.get("prediction") == 1:
        return "HIGH"
    return "LOW"


def normalize_action(doc: dict, tier: str | None = None) -> str:
    action = doc.get("recommended_action")
    if isinstance(action, str) and action.strip():
        return action.strip()
    eff_tier = tier or normalize_risk_tier(doc)
    if eff_tier == "HIGH":
        return "BLOCK_CARD"
    if eff_tier == "MEDIUM_ZERODAY":
        return "SEND_OTP"
    return "ALLOW"


def format_action_label(action: str) -> str:
    return {
        "BLOCK_CARD": "🔒 Khóa thẻ",
        "SEND_OTP": "📲 Gửi OTP",
        "ALLOW": "✅ Cho phép",
    }.get(action, action)


def evaluate_system_status(
    hybrid_hb: dict | None,
    fallback_hb: dict | None,
    now: float,
    timeout_sec: float = 10.0,
) -> dict:
    # TODO(TEAM-TV2): Khi TV2 bật heartbeat _id="consumer-hybrid-v3" (3s/lần) trong services/consumer/app.py, banner tự phản ánh trạng thái thực tế.
    hybrid_age = None
    if isinstance(hybrid_hb, dict):
        last_seen = _finite_float(hybrid_hb.get("last_seen"))
        if last_seen is not None:
            hybrid_age = max(0.0, now - last_seen)

    fb_last_seen = _finite_float(fallback_hb.get("last_seen")) if isinstance(fallback_hb, dict) else None
    if (
        fb_last_seen is not None
        and (now - fb_last_seen) <= timeout_sec
        and (fallback_hb.get("degraded_mode") is True or fallback_hb.get("mode") == "DEGRADED_MODE")
    ):
        return {
            "is_degraded": True,
            "label": "DEGRADED_MODE",
            "reason": "fallback-rule-worker đang chạy chế độ dự phòng (DEGRADED_MODE)",
            "hybrid_age": hybrid_age,
        }

    if isinstance(hybrid_hb, dict):
        status = hybrid_hb.get("status")
        if status != "ALIVE":
            return {
                "is_degraded": True,
                "label": "DEGRADED_MODE",
                "reason": f"consumer-hybrid-v3 ở trạng thái {status or 'UNKNOWN'}",
                "hybrid_age": hybrid_age,
            }
        if hybrid_age is None or hybrid_age > timeout_sec:
            age_txt = f"{hybrid_age:.1f}s" if hybrid_age is not None else "không rõ"
            return {
                "is_degraded": True,
                "label": "DEGRADED_MODE",
                "reason": f"consumer-hybrid-v3 mất heartbeat ({age_txt} > {timeout_sec:.0f}s)",
                "hybrid_age": hybrid_age,
            }
        return {
            "is_degraded": False,
            "label": "NORMAL",
            "reason": f"consumer-hybrid-v3 ALIVE ({hybrid_age:.1f}s trước)",
            "hybrid_age": hybrid_age,
        }

    return {
        "is_degraded": False,
        "label": "NORMAL",
        "reason": "Chờ heartbeat từ consumer-hybrid-v3 & fallback-rule-worker",
        "hybrid_age": None,
    }


def effective_risk_tier_expr() -> dict:
    """MongoDB aggregation expression supporting both Hybrid 3-tier docs and legacy rf_v2 docs."""
    return {
        "$cond": [
            {"$in": ["$risk_tier", list(RISK_TIERS)]},
            "$risk_tier",
            {
                "$cond": [
                    {"$or": [{"$eq": ["$status", "FRAUD"]}, {"$eq": ["$prediction", 1]}]},
                    "HIGH",
                    "LOW",
                ]
            },
        ]
    }


def build_match(run_id: str, model_version: str, risk_tier: str = "Tất cả") -> dict:
    match: dict = {}
    if run_id and run_id.strip():
        match["run_id"] = run_id.strip()
    if model_version and model_version != "Tất cả":
        match["model_version"] = model_version
    if risk_tier in RISK_TIERS:
        match["$expr"] = {"$eq": [effective_risk_tier_expr(), risk_tier]}
    return match


def _tier_metrics_group(group_id) -> dict:
    is_high = {"$eq": ["$_tier", "HIGH"]}
    is_zd = {"$eq": ["$_tier", "MEDIUM_ZERODAY"]}
    is_risky = {"$in": ["$_tier", ["HIGH", "MEDIUM_ZERODAY"]]}
    is_legit_pred = {"$not": [is_risky]}
    act1 = {"$eq": ["$actual_class", 1]}
    act0 = {"$eq": ["$actual_class", 0]}
    return {
        "_id": group_id,
        "total": {"$sum": 1},
        "high_count": _cnt(is_high),
        "zeroday_count": _cnt(is_zd),
        "flagged": _cnt(is_risky),
        "tp": _cnt({"$and": [act1, is_risky]}),
        "fp": _cnt({"$and": [act0, is_risky]}),
        "fn": _cnt({"$and": [act1, is_legit_pred]}),
        "tn": _cnt({"$and": [act0, is_legit_pred]}),
        "avg_latency": {"$avg": "$latency_ms"},
        "p95_latency": {
            "$percentile": {"input": "$latency_ms", "p": [0.95], "method": "approximate"}
        },
        "risky_amount": {"$sum": {"$cond": [is_risky, {"$ifNull": ["$Amount", 0]}, 0]}},
    }


def build_kpi_pipeline(run_id: str, model_version: str, risk_tier: str = "Tất cả") -> list[dict]:
    base_match = build_match(run_id, model_version)
    pipeline: list[dict] = [
        {"$match": base_match},
        {"$addFields": {"_tier": effective_risk_tier_expr()}},
    ]
    if not model_version or model_version == "Tất cả":
        # Tránh cộng đúp khi Shadow Twin ghi 2 bản ghi cho cùng transaction_id (ưu tiên hybrid_v3 > fallback_rules > rf_v2)
        pipeline.extend(
            [
                {
                    "$addFields": {
                        "_prio": {
                            "$switch": {
                                "branches": [
                                    {"case": {"$eq": ["$model_version", "hybrid_v3"]}, "then": 1},
                                    {"case": {"$eq": ["$model_version", "fallback_rules"]}, "then": 2},
                                    {"case": {"$eq": ["$model_version", "rf_v2"]}, "then": 3},
                                ],
                                "default": 4,
                            }
                        }
                    }
                },
                {
                    "$group": {
                        "_id": "$transaction_id",
                        "doc": {
                            "$top": {
                                "sortBy": {"_prio": 1, "processed_at": -1},
                                "output": {
                                    "_tier": "$_tier",
                                    "actual_class": "$actual_class",
                                    "latency_ms": "$latency_ms",
                                    "Amount": "$Amount",
                                },
                            }
                        },
                    }
                },
                {"$replaceRoot": {"newRoot": "$doc"}},
            ]
        )
    if risk_tier in RISK_TIERS:
        pipeline.append({"$match": {"_tier": risk_tier}})
    pipeline.append({"$group": _tier_metrics_group(None)})
    return pipeline


def build_shadow_twin_pipeline(run_id: str) -> list[dict]:
    match: dict = {"model_version": {"$in": ["rf_v2", "hybrid_v3"]}}
    if run_id and run_id.strip():
        match["run_id"] = run_id.strip()
    return [
        {"$match": match},
        {"$addFields": {"_tier": effective_risk_tier_expr()}},
        {"$group": _tier_metrics_group("$model_version")},
    ]


def _extract_p95(val) -> float:
    if isinstance(val, list):
        val = val[0] if val else None
    parsed = _finite_float(val)
    return 0.0 if parsed is None else parsed


def compute_metrics(a: dict) -> dict:
    tp = int(a.get("tp") or 0)
    fp = int(a.get("fp") or 0)
    fn = int(a.get("fn") or 0)
    tn = int(a.get("tn") or 0)
    total = int(a.get("total") or 0)
    high_count = int(a.get("high_count") or 0)
    zeroday_count = int(a.get("zeroday_count") or 0)
    labeled_flagged = tp + fp
    if a.get("flagged") is not None:
        flagged = int(a["flagged"])
    elif "high_count" in a or "zeroday_count" in a:
        flagged = high_count + zeroday_count
    else:
        flagged = labeled_flagged
    avg_lat = _finite_float(a.get("avg_latency"))
    risky_amt = _finite_float(a.get("risky_amount"))
    if risky_amt is None:
        risky_amt = _finite_float(a.get("flagged_amount"))
    return {
        "total": total,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "high_count": high_count,
        "zeroday_count": zeroday_count,
        "flagged": flagged,
        "precision": (tp / labeled_flagged * 100.0) if labeled_flagged else 0.0,
        "recall": (tp / (tp + fn) * 100.0) if (tp + fn) else 0.0,
        "avg_latency": 0.0 if avg_lat is None else avg_lat,
        "p95_latency": _extract_p95(a.get("p95_latency")),
        "flagged_amount": 0.0 if risky_amt is None else risky_amt,
    }


def merge_model_options(distinct_models: list[str]) -> list[str]:
    extras = sorted(m for m in distinct_models if m and m not in KNOWN_MODELS)
    return ["Tất cả", *KNOWN_MODELS, *extras]


def prepare_display_df(docs: list[dict]) -> pd.DataFrame:
    if not docs:
        return pd.DataFrame()
    df = pd.DataFrame(docs).copy()
    tiers = [normalize_risk_tier(d) for d in docs]
    actions = [normalize_action(d, t) for d, t in zip(docs, tiers)]
    df["risk_tier"] = tiers
    df["recommended_action"] = actions
    df["action_label"] = [format_action_label(a) for a in actions]
    if "anomaly_score" not in df.columns:
        df["anomaly_score"] = None
    if "alert_queued" not in df.columns:
        df["alert_queued"] = False
    if "degraded_mode" not in df.columns:
        df["degraded_mode"] = False
    df["airlock_status"] = df["alert_queued"].apply(lambda v: "📤 Đã đẩy" if v is True else "—")
    df["mode_label"] = df["degraded_mode"].apply(lambda v: "⚠️ DEGRADED" if v is True else "NORMAL")
    return df


@st.cache_resource
def get_collections():
    uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    db_name = os.getenv("MONGO_DB_NAME", "fraud_detection_db")
    tx_name = os.getenv("MONGO_COLLECTION_NAME", "transactions_log")
    hb_name = os.getenv("HEARTBEAT_COLLECTION_NAME", "service_heartbeats")
    client = MongoClient(uri, serverSelectionTimeoutMS=5000, **mongo_client_kwargs(uri))
    db = client[db_name]
    tx_col = db[tx_name]
    hb_col = db[hb_name]
    try:
        tx_col.create_index([("processed_at", -1)])
        tx_col.create_index([("model_version", 1), ("processed_at", -1)])
        tx_col.create_index([("run_id", 1), ("model_version", 1), ("processed_at", -1)])
    except PyMongoError as exc:
        print(f"[dashboard] Index creation skipped: {exc}", file=sys.stderr)
    return tx_col, hb_col


def _cnt(cond):
    return {"$sum": {"$cond": [cond, 1, 0]}}


def _render_shadow_twin(tx_col, run_id: str) -> None:
    st.subheader("🪞 Đối chiếu Shadow Twin (`rf_v2` vs `hybrid_v3`)")
    rows = list(tx_col.aggregate(build_shadow_twin_pipeline(run_id)))
    by_model = {r["_id"]: compute_metrics(r) for r in rows if r.get("_id")}
    if not by_model:
        st.info("Chưa có dữ liệu đối chiếu Shadow Twin cho bộ lọc `run_id` hiện tại.")
        return

    rf_m = by_model.get("rf_v2")
    hyb_m = by_model.get("hybrid_v3")
    if rf_m and hyb_m:
        extra_zd = max(0, hyb_m["zeroday_count"] - rf_m["zeroday_count"])
        st.success(
            f"✨ **`hybrid_v3` bắt thêm +{extra_zd} ca Zero-day** so với baseline `rf_v2` "
            f"(Tổng cờ rủi ro: {hyb_m['flagged']} vs {rf_m['flagged']})."
        )

    table_rows = []
    for mv in ("rf_v2", "hybrid_v3"):
        if mv in by_model:
            m = by_model[mv]
            table_rows.append(
                {
                    "model_version": mv,
                    "Tổng GD": m["total"],
                    "HIGH": m["high_count"],
                    "MEDIUM_ZERODAY": m["zeroday_count"],
                    "Precision (%)": round(m["precision"], 2),
                    "Recall (%)": round(m["recall"], 2),
                    "Độ trễ TB (ms)": round(m["avg_latency"], 1),
                    "p95 (ms)": round(m["p95_latency"], 1),
                }
            )
    comp_df = pd.DataFrame(table_rows)

    c_tbl, c_chart = st.columns([1.25, 1])
    with c_tbl:
        st.dataframe(comp_df, use_container_width=True, hide_index=True)
    with c_chart:
        fig = go.Figure()
        metrics_labels = ["HIGH", "MEDIUM_ZERODAY", "Precision (%)", "Recall (%)"]
        for mv, color in (("rf_v2", "#5DADE2"), ("hybrid_v3", "#F39C12")):
            if mv in by_model:
                m = by_model[mv]
                fig.add_trace(
                    go.Bar(
                        name=mv,
                        x=metrics_labels,
                        y=[m["high_count"], m["zeroday_count"], round(m["precision"], 1), round(m["recall"], 1)],
                        marker_color=color,
                    )
                )
        fig.update_layout(
            barmode="group",
            height=260,
            margin=dict(l=10, r=10, t=25, b=10),
            legend=dict(orientation="h", yanchor="bottom", y=1.02),
        )
        st.plotly_chart(fig, use_container_width=True)


def _render_scatter(tx_col, run_id: str, rf_th: float, if_th: float) -> None:
    st.subheader("🧭 Hybrid Risk Quadrant (RF fraud_score × IF anomaly_score)")
    q: dict = {"model_version": "hybrid_v3", "anomaly_score": {"$ne": None}}
    if run_id and run_id.strip():
        q["run_id"] = run_id.strip()
    scatter_docs = list(tx_col.find(q, {"_id": 0}).sort("processed_at", -1).limit(500))
    if not scatter_docs:
        st.info("Chưa có bản ghi `hybrid_v3` có `anomaly_score` để vẽ Hybrid Risk Quadrant.")
        return

    sdf = prepare_display_df(scatter_docs)
    sdf["anomaly_score"] = pd.to_numeric(sdf["anomaly_score"], errors="coerce")
    sdf["fraud_score"] = pd.to_numeric(sdf["fraud_score"], errors="coerce")
    sdf = sdf.dropna(subset=["anomaly_score", "fraud_score"])
    if sdf.empty:
        st.info("Chưa có điểm hợp lệ cho Scatter.")
        return

    fig = px.scatter(
        sdf,
        x="fraud_score",
        y="anomaly_score",
        color="risk_tier",
        color_discrete_map=TIER_COLORS,
        hover_data=[
            c
            for c in ("transaction_id", "Amount", "recommended_action", "actual_class", "is_synthetic_zeroday", "latency_ms")
            if c in sdf.columns
        ],
        labels={"fraud_score": "RF fraud_score", "anomaly_score": "IF anomaly_score", "risk_tier": "Tầng rủi ro"},
    )
    fig.add_vline(x=rf_th, line_dash="dash", line_color="#E74C3C", annotation_text=f"RF={rf_th:.3f}")
    fig.add_hline(y=if_th, line_dash="dash", line_color="#F39C12", annotation_text=f"IF={if_th:.2f}")
    fig.update_layout(height=360, margin=dict(l=10, r=10, t=30, b=10))
    st.plotly_chart(fig, use_container_width=True)


def main():
    st.set_page_config(
        page_title="Real-Time Credit Card Fraud Detection",
        page_icon="🛡️",
        layout="wide",
    )

    tx_col, hb_col = get_collections()
    rf_th, if_th, is_if_fallback = load_thresholds()

    st.title("🛡️ Hệ thống Phát hiện Gian lận Thẻ Tín dụng Thời gian thực")
    st.caption("Kafka (KRaft Airlock) → Shadow Twin (Spark RF v2 + Hybrid v3 + Fallback) → MongoDB → Streamlit")

    st.session_state.setdefault("extra_models", [])
    auto_refresh = st.sidebar.checkbox("🔄 Tự động cập nhật (2 giây/lần)", value=True)
    run_id = st.sidebar.text_input("Lọc theo run_id (để trống = tất cả)")
    model_version = st.sidebar.selectbox(
        "Lọc theo model_version", merge_model_options(st.session_state["extra_models"])
    )
    risk_tier = st.sidebar.selectbox("Lọc theo risk_tier", ["Tất cả", *RISK_TIERS])

    st.sidebar.markdown("---")
    st.sidebar.caption(
        f"**Ngưỡng mô hình:**\n"
        f"- RF `threshold`: `{rf_th:.4f}`\n"
        f"- IF `anomaly_threshold`: `{if_th:.2f}`"
        + (" *(chờ TV1 cập nhật)*" if is_if_fallback else "")
    )

    if is_db_reset_allowed(os.getenv("ALLOW_DB_RESET")):
        st.sidebar.markdown("---")
        confirm = st.sidebar.checkbox("Xác nhận xóa toàn bộ dữ liệu DB")
        if st.sidebar.button("🗑️ Xóa dữ liệu cũ để Demo lại", disabled=not confirm):
            try:
                tx_col.delete_many({})
                st.sidebar.success("Đã làm sạch transactions_log!")
            except PyMongoError as exc:
                st.sidebar.error(f"Không xóa được database: {exc}")

    timeout_sec = float(os.getenv("HEARTBEAT_TIMEOUT_SEC", "10"))
    match = build_match(run_id, model_version, risk_tier)

    @st.fragment(run_every=2 if auto_refresh else None)
    def render_dashboard():
        try:
            distinct_models = [v for v in tx_col.distinct("model_version") if v]
            new_extras = sorted(m for m in distinct_models if m not in KNOWN_MODELS)
            if new_extras != st.session_state["extra_models"]:
                st.session_state["extra_models"] = new_extras
                st.rerun()

            hbs = {
                doc["_id"]: doc
                for doc in hb_col.find({"_id": {"$in": ["consumer-hybrid-v3", "fallback-rule-worker"]}})
            }
            status_info = evaluate_system_status(
                hbs.get("consumer-hybrid-v3"),
                hbs.get("fallback-rule-worker"),
                time.time(),
                timeout_sec=timeout_sec,
            )
            if status_info["is_degraded"]:
                st.error(f"🔴 **DEGRADED_MODE** — {status_info['reason']}")
            else:
                st.success(f"🟢 **NORMAL** — {status_info['reason']}")

            agg = list(tx_col.aggregate(build_kpi_pipeline(run_id, model_version, risk_tier)))
            recent_docs = (
                list(tx_col.find(match, {"_id": 0}).sort("processed_at", -1).limit(200))
                if agg
                else []
            )
        except PyMongoError as exc:
            st.error(f"Lỗi truy vấn MongoDB: {exc}")
            return

        m = compute_metrics(agg[0]) if agg else None
        if m is not None:
            total = m["total"]
            high_pct = (m["high_count"] / total * 100.0) if total else 0.0
            zd_pct = (m["zeroday_count"] / total * 100.0) if total else 0.0
            c = st.columns(6)
            c[0].metric("Tổng GD đã quét", f"{total:,}")
            c[1].metric("🚨 HIGH", f"{m['high_count']:,} ({high_pct:.1f}%)")
            c[2].metric("🟠 ZERO-DAY", f"{m['zeroday_count']:,} ({zd_pct:.1f}%)")
            c[3].metric("💰 Tổng tiền rủi ro", f"${m['flagged_amount']:,.2f}")
            c[4].metric("⚡ Độ trễ TB", f"{m['avg_latency']:.0f} ms")
            c[5].metric("🎯 Precision / Recall", f"{m['precision']:.1f}% / {m['recall']:.1f}%")
            st.caption(
                "Lưu ý: KPI ưu tiên `hybrid_v3 > fallback_rules > rf_v2` khi chọn `Tất cả` để tránh cộng đúp; "
                "Precision/Recall tính cả `HIGH` và `MEDIUM_ZERODAY`."
            )
        else:
            st.info(
                "⏳ Không có bản ghi khớp bộ lọc `model_version` / `risk_tier` hiện tại "
                "(hoặc đang chờ dữ liệu từ Kafka / `seed_mock_mongo.py`)."
            )
        st.divider()

        try:
            _render_shadow_twin(tx_col, run_id)
            st.divider()
            _render_scatter(tx_col, run_id, rf_th, if_th)
            st.divider()
        except PyMongoError as exc:
            st.error(f"Lỗi tải Shadow Twin / Scatter: {exc}")

        if m is None:
            return

        recent = prepare_display_df(recent_docs)
        if recent.empty:
            st.info("⏳ Chưa có giao dịch hiển thị...")
            return

        # TODO(TEAM-TV2): Khi consumer-hybrid-v3 ghi alert_queued=True và alert-worker gắn notifier.py, cột Airlock phản ánh trạng thái đẩy cảnh báo thực tế.
        left, right = st.columns([1.3, 1])
        with left:
            st.subheader("🚨 Hàng đợi cảnh báo (`HIGH` & `MEDIUM_ZERODAY`)")
            fr = recent[recent["risk_tier"].isin(["HIGH", "MEDIUM_ZERODAY"])]
            alert_cols = [
                k
                for k in [
                    "transaction_id",
                    "model_version",
                    "Amount",
                    "fraud_score",
                    "anomaly_score",
                    "risk_tier",
                    "action_label",
                    "airlock_status",
                    "mode_label",
                ]
                if k in fr.columns
            ]
            if len(fr) and alert_cols:
                st.dataframe(fr[alert_cols].head(20), use_container_width=True, hide_index=True)
            else:
                st.success("Chưa có cảnh báo HIGH / MEDIUM_ZERODAY trong 200 giao dịch gần nhất.")

        with right:
            st.subheader("🧮 Confusion matrix (toàn bộ)")
            st.table(
                pd.DataFrame(
                    [[m["tn"], m["fp"]], [m["fn"], m["tp"]]],
                    index=["Thực: LEGIT", "Thực: FRAUD"],
                    columns=["Dự đoán: LEGIT", "Dự đoán: RỦI RO"],
                )
            )
            st.subheader("⏱️ Độ trễ 50 giao dịch gần nhất (ms)")
            if "latency_ms" in recent.columns:
                lat = recent["latency_ms"].dropna()
                if not lat.empty:
                    st.line_chart(lat.head(50)[::-1].reset_index(drop=True))
                    st.caption(f"p95 (200 gần nhất): {lat.quantile(0.95):.0f} ms")

        st.subheader("📋 Nhật ký 25 giao dịch gần nhất")
        log_cols = [
            k
            for k in [
                "transaction_id",
                "model_version",
                "Amount",
                "fraud_score",
                "anomaly_score",
                "risk_tier",
                "action_label",
                "airlock_status",
                "mode_label",
                "actual_class",
                "latency_ms",
            ]
            if k in recent.columns
        ]
        view = recent[log_cols].head(25)

        def hl(row):
            tier = getattr(row, "risk_tier", "LOW")
            if tier == "HIGH":
                style = "background-color:#ffcccc;color:#900;font-weight:bold"
            elif tier == "MEDIUM_ZERODAY":
                style = "background-color:#ffe5b4;color:#8a4b00;font-weight:bold"
            else:
                style = ""
            return [style for _ in row]

        st.dataframe(view.style.apply(hl, axis=1), use_container_width=True, hide_index=True)

    render_dashboard()


if __name__ == "__main__":
    main()
