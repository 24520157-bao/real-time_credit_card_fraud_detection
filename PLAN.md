# Kế hoạch Thống nhất Nhóm — IE212 Real-time Credit Card Fraud Detection

> **Repository:** `https://github.com/24520157-bao/real-time_credit_card_fraud_detection`  
> **Kiến trúc chốt (Local-First):** Docker Compose chạy 100% local (`kafka:9092` + `mongodb://mongodb:27017`) theo mô hình **Airlock 2 mạng + Shadow Twin (`rf_v2` vs `hybrid_v3`) + Circuit Breaker (`DEGRADED_MODE`)**. *(Vẫn giữ `aiven/` trong `.gitignore` và `mongo_client_kwargs()` TLS trong `dashboard` để tương thích ngược.)*  
> **Cập nhật:** 2026-12-15

---

## 1. Tiến độ & Thứ tự Merge (Bắt buộc để không conflict)

> **Đã hoàn thành trên `main`:** Chặng 1–2 (`PR #1` đã merge — `kafka` KRaft, `mongodb`, `producer`, `dashboard`, `consumer-rf-v2` Spark offline). `PR #2` đã đóng và thay bằng `PR #4`.

| Thứ tự | Thành viên | Nhánh / PR | Trạng thái | Việc còn lại |
| :---: | :--- | :--- | :---: | :--- |
| **Merge #0** | **TV3** | `feat/docker-stage-3` (**PR #4** → `main`) | `OPEN` *(sẵn sàng)* | Code + test Chặng 3 (11 trường `ALLOWED_FIELDS`, healthcheck `/tmp/ready`, bọc `KafkaError` cho `poll`/`commit`, `.env.example`, `COPY *.py`, thay `DOCKER_PROGRESS.md` bằng `PLAN.md`) đã xong → **merge PR #4 vào `main` ngay** rồi báo TV1 & TV2 kéo `main`. |
| **Merge #1** | **TV1** | `feat/tv1-hybrid-ml` (**PR #3** → `main`) | `OPEN` *(đã sửa review)* | Phần ML (`ml/train_isolation_forest.py`, `models/isolation_forest.joblib`, `models/threshold.json`, `hybrid_scorer.py`, `test_hybrid_scorer.py`) đã pass review → merge sau PR #4; bổ sung `services/producer/app.py` (`--mode demo\|zeroday\|loadtest`) & `images/hybrid_comparison.png`. |
| **Merge #2** | **TV2** | `feat/tv2-streaming-alerting` → `main` | Chờ Merge #0 & #1 | Kéo `main` sau PR #4 & #3; nâng cấp `services/consumer/` (Hybrid + heartbeat) và `services/alert_worker/notifier.py` (Telegram/Discord + cooldown). |
| **Merge #3** | **TV3** | `feat/docker-stage-4-5` (**PR #5**) | `OPEN` *(xong code TV3)* | Đã xong Shadow Twin Compose, `seed_mock_mongo.py`, Hybrid Dashboard, `fallback-rule-worker`, `README.md` → rebase lên `main` sau Merge #2, diễn tập 3 bài test Demo Checklist, chèn ảnh kết quả vào `README.md` và merge. |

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
- `models/threshold.json`: `threshold = 0.3093509162071882`, `anomaly_threshold = 0.6098302533064458` *(Dashboard fallback `0.62` nếu khóa chưa có)*, `model_version = "hybrid_v3"`, `features = ["V1".."V28", "Amount"]` (29 đặc trưng, bỏ `Time`).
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

### TV1 — Hybrid ML & Producer (`feat/tv1-hybrid-ml`)
- Merge PR #3 ngay sau khi PR #4 vào `main`.
- Hoàn thiện `services/producer/app.py` với `--mode demo|zeroday|loadtest` (đọc CSV dạng streaming/giới hạn để không vượt `mem_limit: 384m` khi chạy `creditcard.csv`) và xuất `images/hybrid_comparison.png`.

### TV2 — Spark Hybrid Consumer & AlertNotifier (`feat/tv2-streaming-alerting`)
- **Consumer (`services/consumer/`):** đổi `Dockerfile` sang `COPY services/consumer/*.py ./`; ghim `scikit-learn==1.9.1` + `joblib` trong `requirements.txt`; cập nhật `app.py` đọc `SCORING_MODE` (`rf_only`/`hybrid`), `PUBLISH_ALERTS`, `HEARTBEAT_ENABLED`, `HEARTBEAT_COLLECTION_NAME` (`service_heartbeats`) & `HEARTBEAT_INTERVAL_SEC` (`3`), nối `HybridScorer`, thêm index `(run_id, model_version, processed_at)` và cập nhật `test_consumer.py`.
- **Alert Worker (`services/alert_worker/`):** tạo `notifier.py`, `test_notifier.py`, `requirements.txt` (Telegram/Discord + cooldown + nhãn `[DEGRADED_MODE]`) và nối vào `send_alerts()` trong `services/alert_worker/app.py`.

### TV3 — Hạ tầng, Fallback, Dashboard & Tích hợp (`feat/docker-stage-3`, `feat/docker-stage-4-5`)
- Merge **PR #4** (`feat/docker-stage-3`) vào `main` và thông báo TV1, TV2 `git pull origin main`.
- Trên **PR #5** (`feat/docker-stage-4-5`): đã hoàn tất các mục Must fix (#1–4) & Should fix (#5–9) PR #5 (`fallback_hb` timeout guard, Kafka error handling ở `STANDBY`/`DEGRADED_MODE`, startup grace & heartbeat polling throttle, giữ `is_synthetic_zeroday`, index `model_version` + `$top` KPI, giữ Shadow Twin/Scatter khi lọc rỗng, `SUSPICIOUS_ZERODAY` trong `seed_mock_mongo.py`, thống nhất `HEARTBEAT_COLLECTION_NAME` & `HEARTBEAT_INTERVAL_SEC`); sau khi Merge #1 & #2 vào `main`, rebase nhánh lên `main`, chạy đủ 3 bài test Demo Checklist, bổ sung ảnh kết quả vào `README.md` và merge PR #5.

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
- [ ] **Merge #0 (`PR #4`):** Code Chặng 3 (11 trường an toàn, healthcheck `/tmp/ready`, `.env.example`) đã xong — chờ bấm merge vào `main`.
- [ ] **Merge #1 (`PR #3` TV1):** Isolation Forest + `HybridScorer` đã pass review — chờ merge sau PR #4 và hoàn thiện Producer `--mode` + `images/hybrid_comparison.png`.
- [ ] **Merge #2 (TV2):** Spark Hybrid Consumer + Heartbeat + `AlertNotifier` Telegram/Discord đã merge vào `main`.
- [x] Chặng 4 & 5.1 (`PR #5` phần TV3): Shadow Twin Compose (`consumer-hybrid-v3`), `seed_mock_mongo.py` (`SUSPICIOUS_ZERODAY`), Hybrid Dashboard + Plotly (`test_dashboard.py` PASS), `fallback-rule-worker` (`test_fallback_worker.py` PASS), `README.md` và các mục Must fix (#1–4) & Should fix (#5–9) PR #5 đã hoàn tất trên nhánh `feat/docker-stage-4-5`.
- [ ] **Merge #3 (`PR #5`) & Demo:** Rebase `feat/docker-stage-4-5` lên `main`, vượt qua đủ 3 bài test Demo Checklist, bổ sung ảnh demo vào `README.md` và merge vào `main`.
