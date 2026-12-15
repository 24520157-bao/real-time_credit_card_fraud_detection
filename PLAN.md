# Kế hoạch Thống nhất Nhóm — IE212 Real-time Credit Card Fraud Detection

> **Repository:** `https://github.com/24520157-bao/real-time_credit_card_fraud_detection`  
> **Kiến trúc chốt (Local-First):** Docker Compose chạy 100% local (`kafka:9092` + `mongodb://mongodb:27017`) theo mô hình **Airlock 2 mạng + Shadow Twin (`rf_v2` vs `hybrid_v3`) + Circuit Breaker (`DEGRADED_MODE`)**. *(Vẫn giữ `aiven/` trong `.gitignore` và `mongo_client_kwargs()` TLS trong `dashboard` để tương thích ngược.)*  
> **Cập nhật:** 2026-12-15

---

## 1. Tiến độ & Thứ tự Merge (Bắt buộc để không conflict)

> **Đã hoàn thành trên `main`:** Chặng 1–2 (`PR #1` đã merge — `kafka` KRaft, `mongodb`, `producer`, `dashboard`, `consumer-rf-v2` Spark offline). `PR #2` đã đóng và thay bằng `PR #4`.

| Thứ tự | Thành viên | Nhánh / PR | Trạng thái | Việc còn lại |
| :---: | :--- | :--- | :---: | :--- |
| **Merge #0** | **TV3** | `feat/docker-stage-3` (**PR #4** → `main`) | ✅ **MERGED** | Hoàn tất Chặng 3 (11 trường `ALLOWED_FIELDS`, healthcheck `/tmp/ready`, bọc `KafkaError`, `.env.example`, `PLAN.md`). |
| **Merge #1** | **TV1** | `feat/tv1-hybrid-ml` (**PR #3**) + `feat/eval-producer` (**PR #7**) → `main` | ✅ **MERGED** | Hoàn tất Isolation Forest (`models/isolation_forest.joblib`), `models/threshold.json`, `HybridScorer`, `ml/evaluate_hybrid.py`, `images/hybrid_comparison.png`, và Producer 3 chế độ (`demo`/`zeroday`/`loadtest`) dùng Reservoir Sampling. |
| **Merge #2** | **TV2** | `feat/tv2-streaming-alerting` (**PR #6** → `main`) | ✅ **MERGED** | Hoàn tất `services/consumer/` (`rf_only`/`hybrid` + heartbeat `service_heartbeats`) và `services/alert_worker/notifier.py` (Telegram/Discord + batching + cooldown + `[DEGRADED_MODE]`). |
| **Merge #3** | **TV3** | `feat/docker-stage-3` (**PR #8** → `main`) | `OPEN` *(đang hoàn thiện)* | Shadow Twin Compose, `seed_mock_mongo.py`, Hybrid Dashboard, `fallback-rule-worker`, `README.md` → đồng bộ `main`, sửa review PR #8, diễn tập 3 bài test Demo Checklist và merge. |

---

## 2. Phạm vi file sở hữu (Chống Git Conflict)

| Vai trò | File được phép tạo / sửa |
| :--- | :--- |
| **TV3 — Merge #0** (`feat/docker-stage-3`) | `.env.example`, `services/alert_worker/{app.py, Dockerfile, test_alert_worker.py}`, `docker-compose.yaml`, `PLAN.md` |
| **TV3 — Chặng 4–5** (`feat/docker-stage-4-5`) | `docker-compose.yaml`, `services/dashboard/{app.py, Dockerfile, requirements.txt, test_dashboard.py, seed_mock_mongo.py}`, `services/fallback_worker/*`, `PLAN.md`, `README.md` |
| **TV1** *(TV3 không sửa sau Merge #0)* | `ml/*`, `services/consumer/{hybrid_scorer.py, test_hybrid_scorer.py}`, `services/producer/*`, `models/*`, `images/hybrid_comparison.png` |
| **TV2** *(TV3 không sửa sau Merge #0)* | `services/consumer/{app.py, Dockerfile, requirements.txt, test_consumer.py}`, `services/alert_worker/{notifier.py, test_notifier.py, requirements.txt}` và `send_alerts()` trong `services/alert_worker/app.py` |
| **Giữ nguyên** | 4 file notebook gốc (`01_*.ipynb` .. `04_*.ipynb`) |

---

## 3. Hợp đồng Dữ liệu Chung (Shared Contract)

### 3.1. MongoDB `fraud_detection_db.transactions_log`
- **Unique Compound Index:** `("transaction_id", 1), ("model_version", 1)` (`unique=True`).
- **19 trường chuẩn (`hybrid_v3`):** `transaction_id`, `run_id`, `model_version`, `Time`, `Amount`, `actual_class`, `is_synthetic_zeroday`, `prediction`, `fraud_score`, `anomaly_score`, `is_anomaly`, `risk_tier`, `status`, `recommended_action`, `alert_queued`, `degraded_mode`, `event_timestamp`, `processed_at`, `latency_ms`.
- **Quy tắc phân 3 tầng (đã chốt khớp `HybridScorer.classify()` của TV1 PR #3):**
  - `HIGH` (`fraud_score >= threshold`): `prediction=1`, `status="FRAUD"`, `recommended_action="BLOCK_CARD"`, `is_anomaly` theo điểm IF.
  - `MEDIUM_ZERODAY` (`fraud_score < threshold` & `anomaly_score >= anomaly_threshold`): `prediction=0`, `is_anomaly=True`, `status="SUSPICIOUS_ZERODAY"`, `recommended_action="SEND_OTP"`.
  - `LOW` (dưới cả 2 ngưỡng): `prediction=0`, `is_anomaly=False`, `status="LEGIT"`, `recommended_action="ALLOW"`.
- **Tương thích ngược trên Dashboard:** Lọc/tô màu ưu tiên theo `risk_tier`; nếu bản ghi cũ thiếu trường thì fallback `risk_tier` (`"HIGH"` khi `status=="FRAUD"` hoặc `prediction==1`, ngược lại `"LOW"`), `recommended_action` (`BLOCK_CARD`/`SEND_OTP`/`ALLOW`), và chỉ vẽ Scatter trên bản ghi có `anomaly_score` không null (`hybrid_v3`).

### 3.2. MongoDB `fraud_detection_db.service_heartbeats`
- **Biến môi trường thống nhất:** `HEARTBEAT_COLLECTION_NAME=service_heartbeats` *(dùng chung cho `consumer-hybrid-v3`, `fallback-rule-worker`, `dashboard`)* và `HEARTBEAT_INTERVAL_SEC=3` *(cho `consumer-hybrid-v3`)*.
- `_id: "consumer-hybrid-v3"` *(TV2 ghi mỗi 3s)*: `service`, `model_version`, `last_seen`, `status` (`ALIVE` | `STOPPED`).
- `_id: "fallback-rule-worker"` *(TV3 ghi mỗi 2s)*: `service`, `mode` (`STANDBY` | `DEGRADED_MODE`), `degraded_mode` (`bool`), `last_seen`, `watched_service: "consumer-hybrid-v3"`.

### 3.3. Kafka Airlock topic `fraud_alerts` (11 trường an toàn — KHÔNG `V1..V28`)
`transaction_id`, `run_id`, `model_version`, `amount`, `fraud_score`, `anomaly_score`, `risk_tier` *(fallback `risk_level` cũ)*, `recommended_action`, `degraded_mode` (`bool`), `latency_ms`, `event_timestamp`.
- Mọi giá trị `NaN`/`Infinity`, nested dict và toàn bộ cột `V1..V28` bị chặn tại `parse_alert()`.

### 3.4. `models/threshold.json`, ML Environment & `.env.example`
- `models/threshold.json`: `threshold = 0.3093509162071882`, `anomaly_threshold = 0.6098302533064458` *(Dashboard fallback `0.3094` / `0.6098` nếu không đọc được file)*, `model_version = "hybrid_v3"`, `features = ["V1".."V28", "Amount"]` (29 đặc trưng, bỏ `Time`).
- `models/isolation_forest.joblib` huấn luyện trên **`scikit-learn==1.9.1`** (Python ≥ 3.11) → TV2 ghim `scikit-learn==1.9.1` và `joblib` trong `services/consumer/requirements.txt`.
- `.env.example` ở gốc repo gồm: `ALERT_ENABLED=true`, `ALERT_INCLUDE_ZERODAY=true`, `ALERT_COOLDOWN_SEC=10`, `TELEGRAM_BOT_TOKEN=`, `TELEGRAM_CHAT_ID=`, `DISCORD_WEBHOOK_URL=`, `ALLOW_DB_RESET=false`, `HEARTBEAT_TIMEOUT_SEC=10`.

---

## 4. Quỹ tài nguyên Docker (WSL2 ~7.5 GB RAM → tổng ~5.5 GB)

| Container | Mạng | `cpus` | `mem_limit` | Vai trò |
| :--- | :--- | :---: | :---: | :--- |
| `ie212-kafka` | `fraud_internal` | — | `900m` | Broker Kafka KRaft 3.9.0 |
| `ie212-mongodb` | `fraud_internal` | — | `768m` | Lưu `transactions_log` + `service_heartbeats` |
| `ie212-consumer-rf-v2` | `fraud_internal` | `1.5` | `1280m` | Shadow Baseline (`SCORING_MODE=rf_only`, `PUBLISH_ALERTS=false`) |
| `ie212-consumer-hybrid-v3` | `fraud_internal` | `1.5` | `1280m` | Primary Hybrid (`SCORING_MODE=hybrid`, `PUBLISH_ALERTS=true`, heartbeat 3s) |
| `ie212-fallback-rule-worker` | `fraud_internal` | — | `192m` | Circuit Breaker giám sát heartbeat → `DEGRADED_MODE` |
| `ie212-alert-worker` | `fraud_internal` + `fraud_external` | — | `192m` | Cổng Airlock gửi Telegram/Discord (11 trường an toàn) |
| `ie212-dashboard` | `fraud_internal` + `fraud_external` | — | `512m` | Streamlit + Plotly (`127.0.0.1:8501`) |
| `producer` *(profile `demo`)* | `fraud_internal` | — | `384m` | Phát luồng `demo` / `zeroday` / `loadtest` rồi tự thoát |

---

## 5. Đầu việc còn lại theo từng thành viên

### TV1 — Hybrid ML & Producer (`PR #3`, `PR #7`) — ✅ Hoàn thành
- Đã merge **PR #3** (`models/isolation_forest.joblib`, `models/threshold.json`, `services/consumer/hybrid_scorer.py`) và **PR #7** (`ml/evaluate_hybrid.py`, `images/hybrid_comparison.png`, `services/producer/zeroday.py`, Producer 3 chế độ dùng Reservoir Sampling).

### TV2 — Spark Hybrid Consumer & AlertNotifier (`PR #6`) — ✅ Hoàn thành
- Đã merge **PR #6**: `services/consumer/` (`SCORING_MODE=rf_only|hybrid`, `HybridScorer`, 19 trường MongoDB, 11 trường Airlock, heartbeat `service_heartbeats`) và `services/alert_worker/notifier.py` (Telegram/Discord + gom batch + cooldown + `[DEGRADED_MODE]`).

### TV3 — Hạ tầng, Fallback, Dashboard & Tích hợp (`PR #4` đã merge, `PR #8` đang hoàn thiện)
- Đã merge **PR #4** (`feat/docker-stage-3`) vào `main`.
- Trên **PR #8**: đã đồng bộ `main`, sửa đủ các góp ý review (Dashboard KPI/dedup/fallback thresholds, `fallback-rule-worker` startup grace 45s cho restart bền vững, dọn TODO & đồng bộ tài liệu); bước cuối là chạy đủ 3 bài test Demo Checklist, bổ sung ảnh demo vào `README.md` và merge vào `main`.

---

## 6. Demo Checklist (3 bài test bắt buộc trước khi bảo vệ)

1. **Airlock 2 chiều & Zero-Leakage:** Từ `consumer-rf-v2`, `consumer-hybrid-v3`, `mongodb`, `fallback-rule-worker` thử nối `1.1.1.1:443` đều bị chặn (`Network is unreachable`). Từ `alert-worker` kết nối ngoài `EXTERNAL_OK`, gửi được Telegram/Discord thật, và payload trên `fraud_alerts` tuyệt đối không chứa `V1..V28`.
2. **Shadow Twin + Zero-day Live:** Chạy song song `consumer-rf-v2` & `consumer-hybrid-v3`, mở `http://127.0.0.1:8501`, bắn `producer` với `--mode demo --total 100 --delay 0.2` và `--mode zeroday --total 20 --delay 0.4`. Xác nhận bảng Shadow Twin thể hiện `hybrid_v3` bắt thêm ca Zero-day mà `rf_v2` bỏ sót, biểu đồ Scatter sáng cam góc trên trái, Telegram/Discord gom batch + cooldown đúng.
3. **Chaos Engineering (`docker stop/start` giữa luồng):** Đang bắn giao dịch, chạy `docker stop ie212-consumer-hybrid-v3` rồi `docker start ie212-consumer-hybrid-v3`. Ghi nhận 4 chỉ số cho báo cáo:
   - Thời gian Dashboard bật banner `DEGRADED_MODE` (~10–12s).
   - Số giao dịch `fallback-rule-worker` xử lý thay và bắn cảnh báo `[DEGRADED_MODE]`.
   - Thời gian hồi phục về `NORMAL` sau `docker start`.
   - Truy vấn MongoDB xác nhận `hybrid_v3` có **0 mất, 0 trùng** nhờ Spark Checkpoint + Unique Compound Index.

---

## 7. Checklist nghiệm thu (Definition of Done)

- [x] Chặng 1–2 (`PR #1`): Hạ tầng Airlock, Kafka, MongoDB, Producer, Dashboard, Consumer baseline đã merge vào `main`.
- [x] **Merge #0 (`PR #4`):** Code Chặng 3 (11 trường an toàn, healthcheck `/tmp/ready`, `.env.example`) đã merge vào `main`.
- [x] **Merge #1 (`PR #3` + `PR #7` TV1):** Isolation Forest, `HybridScorer`, đánh giá so sánh (`images/hybrid_comparison.png`) và Producer 3 chế độ Reservoir Sampling đã merge vào `main`.
- [x] **Merge #2 (`PR #6` TV2):** Spark Hybrid Consumer + Heartbeat + `AlertNotifier` Telegram/Discord đã merge vào `main`.
- [x] Chặng 4 & 5.1 (`PR #8` phần TV3): Shadow Twin Compose (`consumer-hybrid-v3`), `seed_mock_mongo.py`, Hybrid Dashboard + Plotly (`test_dashboard.py` PASS), `fallback-rule-worker` (`test_fallback_worker.py` PASS), và các góp ý review PR #8 đã hoàn tất.
- [ ] **Merge #3 (`PR #8`) & Demo:** Vượt qua đủ 3 bài test Demo Checklist trên cụm Docker, bổ sung ảnh demo vào `README.md` và merge vào `main`.
