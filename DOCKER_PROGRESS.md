# Tiến độ Đóng gói & Nâng cấp Kiến trúc Docker — Đồ án IE212 (TV3)

> **Đề tài:** Hệ thống Phát hiện Gian lận Thẻ Tín dụng Thời gian thực (IE212 – Big Data)  
> **Vai trò:** Thành viên 3 — Kỹ sư Hạ tầng Docker, An toàn/Chịu lỗi, Dashboard & Điều phối Tích hợp (DevOps / Frontend / Tech Lead)  
> **Nhánh Git:** `feat/docker-stage-3` *(đang mở PR #4 — thay PR #2 đã đóng)* → tiếp theo `feat/docker-stage-4-5`  
> **Cập nhật lần cuối:** 2026-12-15  
> **Quyết định kiến trúc (Local-First Airlock):** Cụm chính chạy 100% local trên Docker Compose (`kafka:9092` + `mongodb://mongodb:27017`) trong mạng cách ly `fraud_internal` (`internal: true`); không còn bắt buộc Aiven Cloud SSL cho `consumer`/`producer` (vẫn giữ `aiven/` trong `.gitignore` và `mongo_client_kwargs()` TLS trong `dashboard` để tương thích ngược).

---

## 1. Trạng thái tổng quan

- **Vị trí hiện tại:** Hoàn thành **Chặng 1 + Chặng 2** (PR #1 đã merge `main`); **Chặng 3 + Merge #0** đã sửa code, test PASS 100%, commit (`449d141`), push lên `feat/docker-stage-3` và mở **PR #4** *(thay PR #2 đã đóng)*; **chỉ còn merge PR #4 vào `main`** (trước **PR #3** của TV1) và đồng bộ `main` trước khi sang **Chặng 4–5**.
- **Tiến độ tổng thể:** ~60% (Chặng 1–3 + Merge #0 đã đẩy PR #4, chờ merge vào `main` rồi sang Chặng 4–5).

| Chặng | Nội dung | Trạng thái | Tóm tắt kết quả |
| :---: | :--- | :---: | :--- |
| **Chặng 1** | Hạ tầng nền (`kafka` KRaft + `mongodb`) & khung mạng **Airlock** | ✅ Hoàn thành *(PR #1 đã merge)* | `ie212-kafka` và `ie212-mongodb` lên `healthy`; xác nhận `fraud_internal` chặn Internet (`Network is unreachable`). |
| **Chặng 2** | Đóng gói 3 ứng dụng Python từ 4 Notebook (`producer`, `dashboard`, `consumer-rf-v2`) | ✅ Hoàn thành *(PR #1 đã merge)* | Đã xong `producer` (2.1), `dashboard` tại `127.0.0.1:8501` (2.2) và `consumer-rf-v2` Spark 4.0.5 offline (2.3) xử lý 100/100 GD end-to-end. |
| **Chặng 3 + Merge #0** | **Airlock hoàn chỉnh** + cổng `alert-worker` + chốt Hợp đồng nhóm (PR #4) | 🔄 Đang chờ merge PR #4 | Đã xong code + test (`test_alert_worker.py`, `/tmp/ready`, 11 trường Contract 3.3, `.env.example`, Airlock 2 chiều), đã commit `449d141` & mở PR #4; còn merge PR #4 vào `main`. |
| **Chặng 4** | **Shadow Twin Compose & Nâng cấp Hybrid Dashboard** (`feat/docker-stage-4-5`) | ⏳ Chưa làm *(Tiếp theo)* | Thêm `consumer-hybrid-v3` chạy song song `consumer-rf-v2` (cùng image Spark, `cpus: 1.5`, `mem_limit: 1280m`, tách checkpoint), viết `seed_mock_mongo.py` và nâng cấp Dashboard (3 tầng rủi ro, Scatter 2 ngưỡng, Shadow Twin, banner `DEGRADED_MODE`). |
| **Chặng 5** | **Chaos + Circuit Breaker** (`fallback-rule-worker`), Tích hợp 3 nhánh, Demo & `README.md` | ⏳ Chưa làm | Dựng `services/fallback_worker/` (`mem_limit: 192m`, `fraud_internal`), ghép 3 nhánh đúng thứ tự, diễn tập đủ 3 bài test Demo Checklist và cập nhật `README.md`. |

---

## 2. Checklist công việc chi tiết (Đồng bộ TV3)

### Chặng 1 — Hạ tầng nền & Khung Airlock (`✅ Hoàn thành — PR #1 đã merge`)
- [x] Cài WSL2 + Docker Desktop trên Windows 11.
- [x] **Bước 1.1:** Tạo `docker-compose.yaml` khai báo 2 mạng `fraud_internal` (`internal: true`) + `fraud_external`, volume `kafka_data`, `mongo_data`, `kafka` (`apache/kafka:3.9.0` KRaft) và `mongodb` (`mongo:7`). Kiểm chứng Airlock chặn Internet từ `ie212-mongodb` (`Network is unreachable`).
- [x] **Bước 1.2:** Xác nhận `ie212-kafka` và `ie212-mongodb` `healthy`; tạo topic `transactions_input`, `fraud_alerts`; kiểm chứng gửi/nhận Kafka và ghi/đọc MongoDB.

### Chặng 2 — Đóng gói 3 ứng dụng Python từ 4 Notebook (`✅ Hoàn thành — PR #1 đã merge`)
- [x] **Bước 2.1 (`producer`):** Tạo `.dockerignore`, `services/producer/{app.py, Dockerfile, requirements.txt, test_producer.py}`, thêm service `producer` (`profiles: ["demo"]`) vào `docker-compose.yaml`; gửi thành công 100 giao dịch từ `dataset/test_stream.csv` (có `transaction_id`, `run_id`) lên `transactions_input`.
- [x] **Bước 2.2 (`dashboard`):** Tạo `services/dashboard/{app.py, Dockerfile, requirements.txt, test_dashboard.py}`, nối `fraud_internal` + `fraud_external`, bind `127.0.0.1:8501:8501`, chỉ bật `tlsCAFile` khi URI dùng TLS/SRV, khóa xóa DB sau `ALLOW_DB_RESET=true` + checkbox, dùng `@st.fragment(run_every=2)`, `test_dashboard.py` PASS.
- [x] **Bước 2.3 (`consumer-rf-v2`):** Tạo `services/consumer/{app.py, Dockerfile, requirements.txt, test_consumer.py}`, bake sẵn 11 JAR Kafka (`spark-sql-kafka-0-10_2.13:4.0.5`), gắn volume `spark_ckpt_rf_v2`, bật `RawLocalFileSystem`, unique index `(transaction_id, model_version)`, tái sử dụng `MongoClient`/`KafkaProducer`, chặn poison pill `NULL`/`NaN`/`±Inf`, `test_consumer.py` PASS, xử lý 100/100 GD (`restarts=0`).

### Chặng 3 & Bước 0 (Merge #0) — Airlock hoàn chỉnh + Chốt PR #4 (`🔄 Đang chờ merge PR #4`)
- [x] Kiểm chứng Airlock 2 chiều: trong `consumer-rf-v2` & `mongodb` bị chặn `1.1.1.1:443` (`Network is unreachable`); tại `alert-worker` kết nối ngoài `EXTERNAL_OK`.
- [x] Dựng khung `services/alert_worker/{app.py, Dockerfile, requirements.txt, test_alert_worker.py}` nối 2 mạng, chỉ đọc `fraud_alerts`, dedup `(transaction_id, model_version)`, commit offset thủ công sau khi `send_alerts(alerts)` thành công, `LAG=0`.
- [x] **Merge #0.1 (`services/alert_worker/app.py` & `test_alert_worker.py`):** Đồng bộ `ALLOWED_FIELDS` từ 10 lên đúng **11 trường an toàn (Contract 3.3)**: `transaction_id`, `run_id`, `model_version`, `amount`, `fraud_score`, `anomaly_score`, `risk_tier` *(fallback từ `risk_level` cũ, bỏ `risk_level` khỏi payload xuất)*, `recommended_action`, `degraded_mode` *(ép `bool` chặt: `val is True`)*, `latency_ms` *(float hữu hạn hoặc `None`)*, `event_timestamp`; giữ chặt quy tắc loại bỏ `V1..V28` / `NaN` / `Infinity` / nested dict.
- [x] **Merge #0.2 (Vá healthcheck `/tmp/ready` chống `healthy` giả):** Đếm `consecutive_failures` trong `services/alert_worker/app.py` — khi `send_alerts()` lỗi liên tiếp `>= 3` lần thì xóa `/tmp/ready` để container chuyển `unhealthy`; khi gửi thành công trở lại thì tạo lại `/tmp/ready` và reset về `0`; đã bổ sung unit test cho `update_ready_state`.
- [x] **Merge #0.3 (`services/alert_worker/Dockerfile` & `docker-compose.yaml`):**
  - Đổi dòng `COPY` trong `services/alert_worker/Dockerfile` sang `COPY services/alert_worker/*.py ./` để tự nhận `notifier.py` của TV2 ở Merge #2.
  - Truyền 6 biến cảnh báo với giá trị mặc định an toàn vào `alert-worker` (`ALERT_ENABLED: ${ALERT_ENABLED:-true}`, `ALERT_INCLUDE_ZERODAY: ${ALERT_INCLUDE_ZERODAY:-true}`, `ALERT_COOLDOWN_SEC: ${ALERT_COOLDOWN_SEC:-10}`, `TELEGRAM_BOT_TOKEN: ${TELEGRAM_BOT_TOKEN:-}`, `TELEGRAM_CHAT_ID: ${TELEGRAM_CHAT_ID:-}`, `DISCORD_WEBHOOK_URL: ${DISCORD_WEBHOOK_URL:-}`) và đổi `dashboard` sang `ALLOW_DB_RESET: ${ALLOW_DB_RESET:-false}`.
- [ ] **Merge #0.4 (`.env.example` & Merge PR #4):** Đã tạo `.env.example` ở gốc repo theo Mục 4.5, rebuild `alert-worker`, chạy PASS `test_alert_worker.py` + `test_dashboard.py` + `test_consumer.py`, commit (`449d141`), push `feat/docker-stage-3` và mở **PR #4**; **còn merge PR #4 vào `main`** (trước PR #3), đồng bộ `main` local và nhắn TV1, TV2 `git pull origin main`.

### Chặng 4 — Shadow Twin Compose & Nâng cấp Hybrid Dashboard (`⏳ Chưa làm — nhánh feat/docker-stage-4-5`)
- [ ] **4.1 Khai báo Shadow Twin trong `docker-compose.yaml`:**
  - Thêm volume `spark_ckpt_hybrid_v3:`.
  - Đổi mount `consumer-rf-v2` sang `./models:/app/models:ro` (tránh Docker tạo nhầm thư mục rỗng nếu file chưa tồn tại), truyền `MODEL_PATH=/app/models/fraud_rf_v2`, `THRESHOLD_PATH=/app/models/threshold.json`, `SCORING_MODE=rf_only`, `PUBLISH_ALERTS=false`.
  - Thêm service `consumer-hybrid-v3` dùng chung image `ie212-spark-consumer:latest`, mạng `fraud_internal` only, khóa tài nguyên ngang bằng (`cpus: "1.5"`, `mem_limit: 1280m`, `SPARK_DRIVER_MEMORY: 768m`), volume `spark_ckpt_hybrid_v3:/app/checkpoint`, env `SCORING_MODE=hybrid`, `MODEL_VERSION=hybrid_v3`, `SERVICE_NAME=consumer-hybrid-v3`, `MODEL_PATH=/app/models/fraud_rf_v2`, `MODEL_IF_PATH=/app/models/isolation_forest.joblib`, `THRESHOLD_PATH=/app/models/threshold.json`, `PUBLISH_ALERTS=true`, `HEARTBEAT_ENABLED=true`.
  - Mount thêm `./models:/app/models:ro` vào `dashboard` (`THRESHOLD_PATH=/app/models/threshold.json`).
- [ ] **4.2 Viết `services/dashboard/seed_mock_mongo.py` & cập nhật `services/dashboard/Dockerfile`:**
  - Đổi `services/dashboard/Dockerfile` sang `COPY services/dashboard/*.py ./`.
  - Script `seed_mock_mongo.py` chèn ~120 GD mẫu (`run_id="mock-ui-test"`) cho `hybrid_v3` (95 `LOW`, 15 `HIGH`, 10 `MEDIUM_ZERODAY` có `is_synthetic_zeroday=True`, `fraud_score` `[0.05, 0.25]`, `anomaly_score` `[0.65, 0.85]`) và `rf_v2` (cùng 120 `transaction_id`, bỏ sót 10 ca Zero-day) + tùy chọn `--degraded` chèn bản ghi `fallback_rules` và heartbeat `DEGRADED_MODE`.
- [ ] **4.3 Nâng cấp `services/dashboard/app.py`, `requirements.txt` & `test_dashboard.py`:**
  - Thêm `plotly>=5.22,<6` vào `services/dashboard/requirements.txt`.
  - **Banner trạng thái hệ thống** (trong `@st.fragment(run_every=2)`): đọc `service_heartbeats`; hiện banner đỏ `DEGRADED_MODE` nếu `fallback-rule-worker` ở `DEGRADED_MODE` hoặc `consumer-hybrid-v3` mất heartbeat `> 10s`, ngược lại hiện xanh `NORMAL`.
  - **Sidebar:** tự động cập nhật `model_version` (hỗ trợ chọn nhanh `hybrid_v3` / `rf_v2` / `fallback_rules` / `Tất cả` không cần bấm F5), thêm bộ lọc `risk_tier` (`Tất cả`, `HIGH`, `MEDIUM_ZERODAY`, `LOW`), hiển thị 2 ngưỡng nạp từ `/app/models/threshold.json` (fallback `anomaly_threshold=0.62` kèm chú thích `(chờ TV1 cập nhật)`), giữ khóa xóa DB `ALLOW_DB_RESET=true` + checkbox.
  - **6 thẻ KPI (MongoDB Aggregation):** Tổng GD đã quét, `🚨 HIGH`, `🟠 ZERO-DAY`, `💰 Tổng tiền rủi ro (HIGH + ZERO-DAY)`, `⚡ Độ trễ TB (ms)`, `🎯 Precision / Recall` *(lưu ý tránh cộng đúp khi chọn `Tất cả` và không bỏ sót `MEDIUM_ZERODAY` có `prediction=0`)*.
  - **Khu vực đối chiếu Shadow Twin (`rf_v2` vs `hybrid_v3` trên cùng `run_id`):** bảng + biểu đồ cột đối chiếu tổng GD, `HIGH`, `MEDIUM_ZERODAY`, Precision, Recall, độ trễ TB & `p95` + dòng nhấn mạnh số ca Zero-day `hybrid_v3` bắt thêm.
  - **Hybrid Risk Quadrant (Plotly Scatter 2 ngưỡng):** X=`fraud_score`, Y=`anomaly_score` (lọc bản ghi `hybrid_v3` có `anomaly_score`), 2 đường nét đứt `threshold` & `anomaly_threshold`, 3 màu (`#E74C3C` `HIGH`, `#F39C12` `MEDIUM_ZERODAY`, `#2ECC71` `LOW`), hover chi tiết.
  - **Hàng đợi cảnh báo, Confusion Matrix, Độ trễ & Nhật ký 25 GD:** lọc `HIGH` & `MEDIUM_ZERODAY`, hiển thị `🔒 Khóa thẻ` / `📲 Gửi OTP` & trạng thái Airlock; tô màu nền đỏ/cam + nhãn `⚠️ DEGRADED`; đảm bảo tương thích ngược bản ghi cũ thiếu `risk_tier`/`anomaly_score`/`recommended_action`/`alert_queued`.
  - Cập nhật `services/dashboard/test_dashboard.py` (test KPI có `MEDIUM_ZERODAY`, fallback bản ghi cũ, nhận diện `DEGRADED_MODE`) và chạy PASS.

### Chặng 5 — Chaos Engineering, Circuit Breaker & Tích hợp Demo (`⏳ Chưa làm — nhánh feat/docker-stage-4-5`)
- [ ] **5.1 Dựng `services/fallback_worker/` (`fallback-rule-worker`):**
  - Tạo `app.py`, `Dockerfile` (`python:3.11-slim-bookworm`), `requirements.txt` (`kafka-python>=2.2,<4`, `pymongo>=4.8,<5`), `test_fallback_worker.py`; khai báo trong `docker-compose.yaml` (`mem_limit: 192m`, chỉ gắn `fraud_internal`, `HEARTBEAT_TIMEOUT_SEC: ${HEARTBEAT_TIMEOUT_SEC:-10}`).
  - Giám sát `service_heartbeats` của `consumer-hybrid-v3` mỗi 2s:
    - Khi `ALIVE` và `now - last_seen <= HEARTBEAT_TIMEOUT_SEC`: giữ `STANDBY` (`degraded_mode=False`), cập nhật heartbeat `_id: "fallback-rule-worker"`, poll + commit nhanh consumer group `fallback-rule-worker-v1` để bám sát cuối `transactions_input`.
    - Khi quá hạn `> HEARTBEAT_TIMEOUT_SEC` hoặc `STOPPED`: bật `DEGRADED_MODE`, cập nhật heartbeat ngay, chấm điểm bằng luật heuristic thuần Python (`Amount`, `|V14|`, `|V17|`, `|V12|`, số chiều `|Vi| >= 5`), bulk upsert MongoDB khóa `("transaction_id", "fallback_rules")` (`degraded_mode=True`, `recommended_action="SEND_OTP"` khi kích hoạt luật), đẩy `fraud_alerts` đúng 11 trường Contract 3.3 (`degraded_mode=True`, không `V1..V28`).
    - Khi `consumer-hybrid-v3` `ALIVE` trở lại: tự hạ về `STANDBY`.
  - Chạy PASS `test_fallback_worker.py` (timeout heartbeat, luật dự phòng, payload `fraud_alerts` 0 `V1..V28`).
- [ ] **5.2 Ghép tích hợp 3 nhánh sạch không conflict theo đúng thứ tự:**
  1. Merge #0 (TV3): `feat/docker-stage-3` (PR #4) → `main` *(merge trước PR #3)*
  2. Merge #1 (TV1): `feat/tv1-hybrid-ml` (PR #3 — đang OPEN) → `main`
  3. Merge #2 (TV2): `feat/tv2-streaming-alerting` → `main`
  4. Merge #3 (TV3): `feat/docker-stage-4-5` → `main`
- [ ] **5.3 Diễn tập đủ 3 bài test Demo Checklist:**
  - **Test 1 (Airlock 2 chiều & Zero-Leakage):** `consumer-rf-v2`, `consumer-hybrid-v3`, `mongodb`, `fallback-rule-worker` bị chặn `1.1.1.1:443`; `alert-worker` `EXTERNAL_OK`, gửi Telegram/Discord thật, `fraud_alerts` tuyệt đối không chứa `V1..V28`.
  - **Test 2 (Shadow Twin + Zero-day Live):** chạy `producer` `--mode demo --total 100 --delay 0.2` và `--mode zeroday --total 20 --delay 0.4`; xác nhận bảng Shadow Twin bắt thêm Zero-day, Scatter cam góc trên trái, Telegram/Discord gom batch + cooldown.
  - **Test 3 (Chaos `docker stop/start ie212-consumer-hybrid-v3` giữa luồng):** ghi nhận đủ 4 chỉ số cho báo cáo: (a) thời gian bật `DEGRADED_MODE` (~10–12s); (b) số GD `fallback-rule-worker` đỡ hộ & cảnh báo `[DEGRADED_MODE]`; (c) thời gian hồi phục về `NORMAL` sau `docker start`; (d) truy vấn MongoDB xác nhận `hybrid_v3` **0 mất, 0 trùng**.
- [ ] **5.4 Cập nhật `README.md`:** sơ đồ kiến trúc Airlock + Shadow Twin + Circuit Breaker, nhúng `images/hybrid_comparison.png`, ảnh Dashboard mới & Telegram/Discord, hướng dẫn `docker compose up -d`, `.env.example`, các lệnh demo (`demo`, `zeroday`, `loadtest`, `chaos`), cấu trúc `services/`, `ml/`, `models/` (giữ nguyên 4 `.ipynb` gốc, không hardcode đường dẫn cá nhân).

---

## 3. Phân định Phạm vi File (Chống Git Conflict)

| Vai trò | Phạm vi file sở hữu |
| :--- | :--- |
| **✅ TV3 — Merge #0** (`feat/docker-stage-3`) | `.env.example`, `services/alert_worker/{app.py, Dockerfile, test_alert_worker.py}`, `docker-compose.yaml`, `DOCKER_PROGRESS.md` |
| **✅ TV3 — Chặng 4–5** (`feat/docker-stage-4-5`) | `docker-compose.yaml`, `services/dashboard/{app.py, Dockerfile, requirements.txt, test_dashboard.py, seed_mock_mongo.py}`, `services/fallback_worker/*`, `DOCKER_PROGRESS.md`, `README.md` |
| **⛔ TV1** *(TV3 không sửa sau Merge #0)* | `ml/*`, `services/consumer/hybrid_scorer.py`, `services/consumer/test_hybrid_scorer.py`, `services/producer/*`, `models/*`, `images/hybrid_comparison.png` |
| **⛔ TV2** *(TV3 không sửa sau Merge #0)* | `services/consumer/{app.py, Dockerfile, requirements.txt, test_consumer.py}`, `services/alert_worker/{notifier.py, test_notifier.py, requirements.txt}` và hàm `send_alerts()` trong `services/alert_worker/app.py` sau Merge #0 |
| **🔒 Giữ nguyên** | 4 file notebook gốc (`01_*.ipynb` .. `04_*.ipynb`) |

---

## 4. Hợp đồng Dữ liệu Chung (Shared Contract TV1 – TV2 – TV3)

### 4.1. MongoDB `fraud_detection_db.transactions_log`
- **Unique Compound Index:** `("transaction_id", 1), ("model_version", 1)` (`unique=True`).
- **19 trường chuẩn (`hybrid_v3`):** `transaction_id`, `run_id`, `model_version`, `Time`, `Amount`, `actual_class`, `is_synthetic_zeroday`, `prediction`, `fraud_score`, `anomaly_score`, `is_anomaly`, `risk_tier` (`HIGH` / `MEDIUM_ZERODAY` / `LOW`), `status` (`FRAUD` / `SUSPICIOUS_ZERODAY` / `LEGIT`), `recommended_action` (`BLOCK_CARD` / `SEND_OTP` / `ALLOW`), `alert_queued`, `degraded_mode`, `event_timestamp`, `processed_at`, `latency_ms`.
- **Quy tắc phân 3 tầng khớp `HybridScorer.classify()` (`services/consumer/hybrid_scorer.py` — TV1 PR #3):**
  - `HIGH` (`fraud_score >= threshold`): `prediction=1`, `status="FRAUD"`, `recommended_action="BLOCK_CARD"`, `is_anomaly` theo điểm IF.
  - `MEDIUM_ZERODAY` (`fraud_score < threshold` và `anomaly_score >= anomaly_threshold`): `prediction=0`, `is_anomaly=True`, `status="SUSPICIOUS_ZERODAY"`, `recommended_action="SEND_OTP"`.
  - `LOW` (dưới cả 2 ngưỡng): `prediction=0`, `is_anomaly=False`, `status="LEGIT"`, `recommended_action="ALLOW"`.
- **Tương thích ngược bắt buộc trên Dashboard:**
  - Lọc/tô màu ưu tiên theo `risk_tier` (chấp nhận trực tiếp `status == "SUSPICIOUS_ZERODAY"` của TV1 → `"MEDIUM_ZERODAY"`). Khi gặp bản ghi cũ thiếu `risk_tier`: `"MEDIUM_ZERODAY"` nếu `status == "SUSPICIOUS_ZERODAY"`, `"HIGH"` nếu `status == "FRAUD"` hoặc `prediction == 1`, ngược lại `"LOW"`.
  - `anomaly_score` giữ `None` cho `rf_v2`/`fallback_rules`; Scatter chỉ vẽ bản ghi có `anomaly_score` không null (lọc `hybrid_v3`).
  - `recommended_action` rỗng → `"BLOCK_CARD"` (`HIGH`), `"SEND_OTP"` (`MEDIUM_ZERODAY`), `"ALLOW"` (`LOW`).

### 4.2. MongoDB `fraud_detection_db.service_heartbeats`
- `_id: "consumer-hybrid-v3"` (TV2 cập nhật mỗi 3s): `service`, `model_version`, `last_seen`, `status` (`ALIVE` / `STOPPED`).
- `_id: "fallback-rule-worker"` (TV3 cập nhật mỗi 2s): `service`, `mode` (`STANDBY` / `DEGRADED_MODE`), `degraded_mode` (`bool`), `last_seen`, `watched_service: "consumer-hybrid-v3"`.

### 4.3. Kafka topic Airlock `fraud_alerts` (11 trường an toàn — KHÔNG `V1..V28`)
`transaction_id`, `run_id`, `model_version`, `amount`, `fraud_score`, `anomaly_score`, `risk_tier` *(fallback `risk_level` cũ)*, `recommended_action`, `degraded_mode` (`bool`), `latency_ms`, `event_timestamp`.

### 4.4. File `models/threshold.json` & Artifact của TV1 (PR #3)
- **`models/threshold.json`:** `threshold` = `0.3093509162071882` (RF hiện tại trên `main`), `anomaly_threshold` = `0.6098302533064458` (IF trên PR #3 của TV1 — Dashboard giữ fallback mặc định `0.62` khi khóa chưa tồn tại), `model_version` = `"hybrid_v3"`, `features` = 29 đặc trưng `["V1", ..., "V28", "Amount"]` (bỏ `Time`, khớp `models/fraud_rf_v2`).
- **`models/isolation_forest.joblib` (PR #3):** ~1.63 MB, huấn luyện bằng **`scikit-learn==1.9.1`** (yêu cầu Python ≥ 3.11, tương thích `python:3.11-slim-bookworm`) — TV2 cần ghim đúng phiên bản này (+ `joblib` khớp TV1) trong `services/consumer/requirements.txt`.

### 4.5. File `.env.example` (tạo ở gốc repo trong Merge #0)
```env
# === ALERTING (Chạy trong alert-worker trên mạng fraud_external) ===
ALERT_ENABLED=true
ALERT_INCLUDE_ZERODAY=true
ALERT_COOLDOWN_SEC=10
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
DISCORD_WEBHOOK_URL=

# === DASHBOARD ===
ALLOW_DB_RESET=false

# === CIRCUIT BREAKER (Chặng 5) ===
HEARTBEAT_TIMEOUT_SEC=10
```

---

## 5. Quỹ Tài nguyên Docker (WSL2 ~7.5 GB RAM) & Hiện trạng Thực tế

### Quỹ RAM cụm đầy đủ Chặng 5 (~5.5 GB / 7.5 GB WSL2)

| Container | Mạng | `cpus` | `mem_limit` | Vai trò | Trạng thái |
| :--- | :--- | :---: | :---: | :--- | :---: |
| `ie212-kafka` | `fraud_internal` | — | `900m` | Broker KRaft 3.9.0 | ✅ Đang chạy (`healthy`) |
| `ie212-mongodb` | `fraud_internal` | — | `768m` | Lưu kết quả + heartbeats | ✅ Đang chạy (`healthy`) |
| `ie212-consumer-rf-v2` | `fraud_internal` | `1.5` | `1280m` | Shadow Baseline (RF thuần) | ✅ Đang chạy |
| `ie212-consumer-hybrid-v3` | `fraud_internal` | `1.5` | `1280m` | Primary Hybrid (RF + IF + heartbeat) | ⏳ Chặng 4 |
| `ie212-fallback-rule-worker` | `fraud_internal` | — | `192m` | Circuit Breaker → `DEGRADED_MODE` | ⏳ Chặng 5 |
| `ie212-alert-worker` | `fraud_internal` + `fraud_external` | — | `192m` | Cổng Airlock Telegram/Discord | 🔄 Đang chốt Merge #0 |
| `ie212-dashboard` | `fraud_internal` + `fraud_external` | — | `512m` | Streamlit (`127.0.0.1:8501`) | ✅ Đang chạy (`healthy`) |
| `producer` *(profile `demo`)* | `fraud_internal` | — | `384m` | Bắn luồng demo/zeroday/loadtest | ✅ Đã build (`219 MB`) |

### Bài học Kỹ thuật đã xử lý (Chặng 1–3)
1. **Kafka 3.9.0 `KAFKA-18281`:** Dùng `KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093"` (không dùng `0.0.0.0`) và named volume `kafka_data:/var/lib/kafka/data` để tránh `Permission denied` với user `appuser`.
2. **Offline Spark Airlock & Windows CRLF:** Ghim `pyspark==4.0.5`, cài `numpy` (bắt buộc cho `pyspark.ml.param`), bake sẵn 11 JAR Kafka lúc build, và bật `spark.hadoop.fs.file.impl=org.apache.hadoop.fs.RawLocalFileSystem` để tránh `ChecksumException` trên `.crc`.
3. **Bền vững offset & chống poison pill:** Named volumes `kafka_data` + `spark_ckpt_rf_v2`, `startingOffsets="earliest"`, unique index `(transaction_id, model_version)`, lọc `NULL`/`NaN`/`±Inf` trước `transform()`, `allow_nan=False`, kiểm `fut.get(timeout=10)`.
4. **Hạng mục cần lưu ý bàn giao cho TV1/TV2 (từ `/ponytail-audit`):**
   - Nhắc TV2 đổi `services/consumer/Dockerfile` sang `COPY services/consumer/*.py ./` (để nhận `hybrid_scorer.py` của TV1), thêm log khi bỏ poison pill và thêm index `(run_id, model_version, processed_at)`.
   - Nhắc TV1 đọc CSV dạng streaming/giới hạn khi nâng cấp `services/producer/app.py` để không vượt `mem_limit: 384m` nếu chạy với `creditcard.csv`.
   - Không `git add` thư mục cũ chưa track `models/fraud_rf_model/`.

---

## 6. Sổ tay Lệnh Docker & Git Hay dùng (Chạy tại `D:\Project\IE212`)

```powershell
# Bật cụm / rebuild sau khi sửa Dockerfile hoặc code
docker compose up -d --build alert-worker
docker compose ps

# Kiểm tra Airlock 2 chiều (mạng nội bộ bị chặn, alert-worker ra ngoài được)
docker compose exec mongodb bash -c "timeout 3 bash -c '</dev/tcp/1.1.1.1/443' && echo CO_MANG || echo BI_CHAN_AIRLOCK"
docker compose exec -T alert-worker python -c "import socket; s=socket.create_connection(('1.1.1.1', 443), timeout=3); s.close(); print('EXTERNAL_OK')"

# Kiểm tra lag consumer group alert-worker
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group alert-worker-v1

# Chạy unit tests trong container
docker compose exec -T alert-worker python test_alert_worker.py
docker compose exec -T consumer-rf-v2 python test_consumer.py
docker compose exec -T dashboard python test_dashboard.py
docker compose --profile demo run --rm producer python test_producer.py

# Chạy demo producer (sau khi TV1 merge mode demo/zeroday)
docker compose --profile demo run --rm producer python app.py --mode demo --total 100 --delay 0.2
docker compose --profile demo run --rm producer python app.py --mode zeroday --total 20 --delay 0.4

# Test Chaos Engineering (Chặng 5)
docker stop ie212-consumer-hybrid-v3
docker start ie212-consumer-hybrid-v3

# Tìm các điểm móc ghép TODO(TEAM-...)
Select-String -Path services\*\*.py, docker-compose.yaml -Pattern "TODO\(TEAM-"

# Sau khi merge PR #4 trên GitHub, đồng bộ main và tạo nhánh Chặng 4–5
git checkout main; git pull origin main
git checkout -b feat/docker-stage-4-5
```
