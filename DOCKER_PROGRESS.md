# Tiến độ Đóng gói & Nâng cấp Kiến trúc Docker — Đồ án IE212

> **Đề tài:** Hệ thống Phát hiện Gian lận Thẻ Tín dụng Thời gian thực (Real-time Credit Card Fraud Detection)  
> **Cập nhật lần cuối:** 2026-12-15  
> **Phạm vi phụ trách:** Chuyển đổi từ Google Colab sang cụm Docker Compose tích hợp **Airlock** (cách ly mạng), **Shadow Twin** (chạy song song 2 mô hình) và **Chaos + Circuit Breaker** (chịu lỗi).

---

## 1. Trạng thái tổng quan

- **Vị trí hiện tại:** Hoàn thành **Chặng 1 + Chặng 2 + Chặng 3 (100%)** — chuẩn bị sang **Chặng 4 (Shadow Twin Deployment)**.
- **Tiến độ tổng thể:** ~60% (6/10 cột mốc chính).

| Chặng | Nội dung | Trạng thái | Tóm tắt kết quả |
| :---: | :--- | :---: | :--- |
| **Chặng 1** | Hạ tầng nền (`kafka` KRaft + `mongodb`) & khung mạng **Airlock** | ✅ Hoàn thành | Cả 2 container lên `healthy`; test thông mạch Kafka/MongoDB xong; xác nhận `fraud_internal` chặn Internet (`Network is unreachable`). |
| **Chặng 2** | Đóng gói 3 ứng dụng Python từ 4 Notebook (`producer`, `dashboard`, `consumer-rf-v2`) | ✅ Hoàn thành (3/3) | Đã xong `producer` (2.1), `dashboard` tại `http://localhost:8501` (2.2) và `consumer-rf-v2` Spark 4.0.5 (2.3) xử lý 100/100 giao dịch end-to-end. |
| **Chặng 3** | **Hướng 1 (Airlock hoàn chỉnh)** + khung `alert-worker` | ✅ Hoàn thành | Đã dựng `alert-worker` nối 2 mạng đọc `fraud_alerts` (lọc cứng 10 trường an toàn: 7 trường `rf_v2` + 3 trường `hybrid_v3`, không `V1..V28`), `test_alert_worker.py` PASS, `LAG=0` và kiểm chứng Airlock 2 chiều thành công. |
| **Chặng 4** | **Hướng 2 (Shadow Twin Deployment)** | ⏳ Chưa làm *(Tiếp theo)* | Chạy song song `consumer-rf-v2` và `consumer-hybrid-v3` từ 1 image Spark với `cpus`/`mem_limit` ngang nhau + Dashboard đối chiếu 2 model. |
| **Chặng 5** | **Hướng 3 (Chaos + Circuit Breaker)** & Diễn tập Demo | ⏳ Chưa làm | Tạo `fallback-rule-worker` giám sát heartbeat (`DEGRADED_MODE`) + chạy đủ 3 bài test Checklist mục 6 (`docker stop/start`). |

---

## 2. Chi tiết 5 Chặng (Checklist)

### Chặng 1 — Hạ tầng nền & Khung Airlock (`✅ Hoàn thành`)
- [x] Cài WSL2 + Docker Desktop trên Windows 11.
- [x] **Bước 1.1:** Tạo `docker-compose.yaml` khai báo 2 mạng `fraud_internal` (`internal: true`) + `fraud_external`, volume `mongo_data`, `kafka` (`apache/kafka:3.9.0` KRaft) và `mongodb` (`mongo:7`). Đã kiểm chứng Airlock chặn kết nối ra Internet từ trong `ie212-mongodb` (`Network is unreachable`).
- [x] **Bước 1.2:** Xác nhận `ie212-kafka` và `ie212-mongodb` đạt trạng thái `healthy`; tạo sẵn topic `transactions_input` và `fraud_alerts`; test thông mạch gửi/nhận tin nhắn Kafka và ghi/đọc MongoDB (đã dọn topic/collection nháp).

### Chặng 2 — Đóng gói 3 ứng dụng Python từ 4 Notebook (`✅ Hoàn thành — 3/3 bước`)
- [x] **Bước 2.1 (`producer`):** Tạo `.dockerignore`, tạo `services/producer/{app.py, requirements.txt, Dockerfile}`, thêm service `producer` (`profiles: ["demo"]`) vào `docker-compose.yaml`, build `ie212-producer:latest` và gửi thành công 100 giao dịch thật từ `dataset/test_stream.csv` (có `transaction_id`, `run_id`) lên topic `transactions_input`.
- [x] **Bước 2.2 (`dashboard`):** Tạo `services/dashboard/{app.py, Dockerfile, requirements.txt, test_dashboard.py}`, thêm service `dashboard` nối 2 mạng `fraud_internal` + `fraud_external`, mở cổng `8501`, chỉ bật `tlsCAFile` khi URI là `mongodb+srv://`/TLS, khóa nút xóa DB sau `ALLOW_DB_RESET=true` + checkbox xác nhận, dùng `@st.fragment(run_every=2)` và lọc `model_version`; kiểm chứng `ie212-dashboard` `healthy`, `test_dashboard.py` PASS, kết nối `mongodb:27017` và `http://localhost:8501/_stcore/health` trả `ok`.
- [x] **Bước 2.3 (`consumer-rf-v2`):** Tạo `services/consumer/{app.py, Dockerfile, requirements.txt, test_consumer.py}`, bake sẵn 11 JAR Kafka (`spark-sql-kafka-0-10_2.13:4.0.5`), gắn volume `spark_ckpt_rf_v2`, dùng `RawLocalFileSystem` (tránh lỗi `.crc` do CRLF Windows Git), khóa ghép `(transaction_id, model_version)`, tái sử dụng `MongoClient`/`KafkaProducer`, chặn poison pill (`NULL`/`NaN`); kiểm chứng `test_consumer.py` PASS, xử lý 100/100 giao dịch (`11 FRAUD`), `fraud_alerts` không rò `V1..V28`, `POISON-1` bị bỏ qua (`restarts=0`), và chặn Internet trong `fraud_internal`.

### Chặng 3 — Hướng 1: Airlock hoàn chỉnh + Khung `alert-worker` (`✅ Hoàn thành`)
- [x] Test chứng minh kết nối ra Internet từ bên trong `consumer-rf-v2` và `mongodb` đều thất bại (bị chặn bởi `internal: true`).
- [x] Dựng `services/alert_worker/{app.py, Dockerfile, requirements.txt, test_alert_worker.py}` nối 2 mạng `fraud_internal` + `fraud_external`, chỉ đọc topic `fraud_alerts`, lọc cứng 10 trường an toàn (7 trường cơ bản + 3 trường tùy chọn cho `hybrid_v3`: `anomaly_score`, `risk_tier`, `recommended_action`; loại bỏ mọi `V1..V28`/trường lạ), chống trùng theo `(transaction_id, model_version)`, commit offset thủ công sau khi `send_alerts(alerts)` thành công và đặt sẵn `# TODO(TEAM-ALERT)` chờ ghép Telegram/Discord webhook. Kiểm chứng: `ie212-alert-worker` `healthy`, `test_alert_worker.py` PASS, xử lý sạch 13 cảnh báo tồn + 13 cảnh báo mới end-to-end (`LAG=0`), và kiểm chứng Airlock 2 chiều (`consumer-rf-v2` bị chặn `1.1.1.1:443`, `alert-worker` ra ngoài `EXTERNAL_OK`).

### Chặng 4 — Hướng 2: Shadow Twin Deployment (`⏳ Chưa làm — *Bước tiếp theo*`)
- [ ] Nhân bản `consumer-hybrid-v3` từ **cùng 1 Docker image Spark**, khóa cùng mức `cpus` và `mem_limit` với `consumer-rf-v2`, tách volume checkpoint (`CHECKPOINT_DIR`); ghim đúng phiên bản `scikit-learn`/`joblib`/`numpy` từ TV1 vào `services/consumer/requirements.txt` để nạp `models/isolation_forest.joblib` + `src/common/hybrid_scorer.py`, và TV2 ghép `HybridScorer` vào `services/consumer/app.py` (khi `MODEL_VERSION=hybrid_v3`), giữ nguyên các trường hiện có của `rf_v2`.
- [ ] Nâng cấp `dashboard` hiển thị đối chiếu song song `rf_v2` vs `hybrid_v3` (số ca bắt được, Precision/Recall, độ trễ TB), bổ sung KPI 3 tầng (`risk_tier`: `HIGH` / `MEDIUM_ZERODAY` / `LOW`), cột hành động đề xuất (`recommended_action`: `BLOCK_CARD` / `SEND_OTP` / `ALLOW`), biểu đồ Scatter `fraud_score` vs `anomaly_score` và tách nhóm `is_synthetic_zeroday`.

### Chặng 5 — Hướng 3: Chaos Engineering + Circuit Breaker & Diễn tập Demo (`⏳ Chưa làm`)
- [ ] Dựng `fallback-rule-worker` (Python gọn nhẹ) theo dõi heartbeat của `consumer-hybrid-v3`; khi ML sập thì tự chuyển sang luật rủi ro dự phòng và bật cờ `DEGRADED_MODE` trên Dashboard.
- [ ] Kiểm chứng đủ 3 tiêu chí Demo Checklist (Airlock, Shadow Twin, và `docker stop`/`docker start` giữa luồng giao dịch: 0 mất, 0 trùng, thời gian hồi phục, số ca lọt trong lúc dự phòng).

---

## 3. Hiện trạng File, Container & Image thực tế

- **Các file Docker đã tạo:**
  - `docker-compose.yaml` (`fraud_internal`, `fraud_external`, `kafka_data`, `mongo_data`, `spark_ckpt_rf_v2`, `kafka`, `mongodb`, `producer`, `dashboard`, `consumer-rf-v2`, `alert-worker`)
  - `.dockerignore` (loại trừ `.git`, `*.ipynb`, `*.md`, `dataset/`, `aiven/`, `images/`, `models/`, `__pycache__/`, `*.pyc`, `.env`, `.venv/`, `.idea/`)
  - `services/producer/app.py`, `services/producer/Dockerfile`, `services/producer/requirements.txt`, `services/producer/test_producer.py`
  - `services/dashboard/app.py`, `services/dashboard/Dockerfile`, `services/dashboard/requirements.txt`, `services/dashboard/test_dashboard.py`
  - `services/consumer/app.py`, `services/consumer/Dockerfile`, `services/consumer/requirements.txt`, `services/consumer/test_consumer.py`
  - `services/alert_worker/app.py`, `services/alert_worker/Dockerfile`, `services/alert_worker/requirements.txt`, `services/alert_worker/test_alert_worker.py`
- **Container đang chạy:** `ie212-kafka` (`Up ... (healthy)`), `ie212-mongodb` (`Up ... (healthy)`), `ie212-dashboard` (`Up ... (healthy)`, `127.0.0.1:8501->8501/tcp`), `ie212-consumer-rf-v2` (`Up`, `restarts=0`), `ie212-alert-worker` (`Up ... (healthy)`).
- **Image hiện có trên máy:** `apache/kafka:3.9.0` (`627 MB`), `mongo:7` (`1.19 GB`), `ie212-producer:latest` (`219 MB`), `ie212-dashboard:latest` (`871 MB`), `ie212-spark-consumer:latest` (`1.68 GB`), `ie212-alert-worker:latest` (`219 MB`).
- **Tài nguyên gốc được giữ nguyên:** 4 notebook `.ipynb`, `models/fraud_rf_v2` (Spark `4.0.5`), `models/threshold.json` (đọc động lúc khởi động), `dataset/test_stream.csv`, `aiven/`.

---

## 4. Ghi chú Phối hợp Nhóm (`TODO(TEAM-...)`) — Hợp đồng Ghép code Thống nhất

Cả nhóm chạy thống nhất theo cụm Docker `services/` trên `main` (Kafka KRaft + MongoDB local + Airlock + Shadow Twin), **bỏ** `src/common/config.py` và Aiven/Atlas. Các điểm móc ghép đều gắn `# TODO(TEAM-...)`:

```powershell
Select-String -Path services\*\*.py, docker-compose.yaml -Pattern "TODO\(TEAM-"
```

### Phân công & Schema đã chốt cho từng phần ghép

1. **`TEAM-ALERT` (TV2 — `services/alert_worker/`):**
   - `services/alert_worker/app.py` (nối `fraud_internal` + `fraud_external`) đọc topic `fraud_alerts`, lọc cứng **10 trường an toàn** (7 trường `rf_v2`: `transaction_id`, `run_id`, `amount`, `fraud_score`, `risk_level`, `model_version`, `event_timestamp` + 3 trường bổ sung `hybrid_v3`: `anomaly_score`, `risk_tier`, `recommended_action`, **tuyệt đối không có `V1..V28`**), và gọi hàm stub theo batch `send_alerts(alerts)` có gắn `# TODO(TEAM-ALERT)`.
   - Khi TV2 rebase lên `main`, chỉ cần ghép `AlertNotifier.notify_batch(alerts)` (Telegram/Discord + gom batch Top 5 + cooldown) để phân biệt tin nhắn `HIGH` (Khóa thẻ) vs `MEDIUM_ZERODAY` (Gửi OTP).

2. **`TEAM-HYBRID` (TV1 Bảo train/Producer + TV2 ghép Consumer):**
   - **TV1:** Train `models/isolation_forest.joblib` trên Python 3.11 + cập nhật `models/threshold.json`; viết `src/common/hybrid_scorer.py` + `src/training/evaluate_hybrid.py` và gửi TV3 đúng phiên bản `scikit-learn`/`joblib`/`numpy` để ghim vào `services/consumer/requirements.txt` ở Chặng 4; nâng cấp `services/producer/app.py` thêm mode `demo` (trộn Zero-day) và `zeroday`.
   - **TV2:** Không viết lại `src/streaming/consumer.py`; ghép `HybridScorer` của TV1 vào `services/consumer/app.py` (khi `MODEL_VERSION=hybrid_v3`).

3. **Schema MongoDB (`fraud_detection_db.transactions_log`):**
   - Giữ nguyên **Unique Compound Index** trên `("transaction_id", "model_version")` (`rf_v2`, `hybrid_v3`, `fallback_rules` ghi song song không đè nhau) và toàn bộ 14 trường hiện có của `rf_v2`: `transaction_id`, `run_id`, `model_version`, `Time`, `Amount`, `actual_class`, `prediction`, `fraud_score`, `risk_level`, `status`, `degraded_mode`, `event_timestamp`, `processed_at`, `latency_ms`.
   - **5 trường bổ sung cho `hybrid_v3`:** `anomaly_score` (`float`), `is_anomaly` (`bool`), `risk_tier` (`"HIGH"` / `"MEDIUM_ZERODAY"` / `"LOW"`), `recommended_action` (`"BLOCK_CARD"` / `"SEND_OTP"` / `"ALLOW"`), `is_synthetic_zeroday` (`bool`).

---

## 5. Ghi chú Kỹ thuật & Bài học Thực tế

### Tài nguyên máy hiện tại
- RAM cấp cho Docker/WSL2: **~7.5 GB** → cần đặt `mem_limit` hợp lý cho từng container để cả cụm 8 container (khi lên đủ Chặng 5) nằm gọn trong ~5.0–5.5 GB.
- Dung lượng ổ đĩa lúc kiểm tra (sau Bước 2.3): ổ `C:` còn ~22.4 GB trống, ổ `D:` còn ~141.8 GB trống (dữ liệu WSL của Docker Desktop đặt tại `D:\DockerDesktopWSL`).

### Lỗi đã gặp & cách đã xử lý (Chặng 1 – 2.3)
1. **Lỗi `KAFKA-18281` trên `apache/kafka:3.9.0`:** Kafka 3.9.0 cấm dùng `0.0.0.0` trong `KAFKA_LISTENERS` khi chạy KRaft → phải dùng `KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093"`.
2. **Quyền ghi & lưu trữ dữ liệu Kafka:** `apache/kafka:3.9.0` chạy bằng user non-root `appuser`, nhưng thư mục `/var/lib/kafka/data` trong image đã cấp quyền `appuser:root` nên gắn **named volume** `kafka_data:/var/lib/kafka/data` kèm `KAFKA_LOG_DIRS: "/var/lib/kafka/data"` chạy ổn định không bị `Permission denied` như bind-mount host trên Windows/WSL2.
3. **Vị trí file khi build Docker & `.dockerignore`:** `requirements.txt` phải đặt đúng trong `services/<tên>/`, và phải chặn `.venv/`, `.idea/` trong `.dockerignore` để không làm phình build context. Lưu ý: nếu `docker compose build` bị lỗi mà vẫn chạy `run`, Docker sẽ chạy lại image cũ còn lưu cache.
4. **`pyspark.ml` bắt buộc cần `numpy`:** dù inference chạy trên JVM, `pyspark.ml.param` vẫn `import numpy` lúc khởi động → đã thêm `numpy` vào `services/consumer/requirements.txt`.
5. **`ChecksumException` trên model Spark checkout bằng Windows Git:** Git đổi `*.txt` trong `models/` sang CRLF làm sai lệch file `.crc` → đã bật `spark.hadoop.fs.file.impl=org.apache.hadoop.fs.RawLocalFileSystem` trong `services/consumer/app.py`.
6. **Đồng bộ offset Kafka vs Spark Checkpoint:** cả `kafka` (`kafka_data`) và `consumer-rf-v2` (`spark_ckpt_rf_v2`) đều dùng named volume bền vững nên offset không bị lệch khi `docker compose down && docker compose up -d`; chỉ dùng `docker compose down -v` khi muốn reset sạch toàn bộ cụm.

### Trạng thái 6 nguyên tắc `/ponytail-audit` & Việc cần vá ở Chặng 3–5
- **Đã áp dụng xong (Bước 2.2 – 2.3 & sửa PR #1):** (1) Ghim Spark `4.0.5` + bake sẵn 11 JAR Kafka; (2) Chặn poison pill `NULL`/`NaN`/`±Infinity` trước `transform()`, dùng `math.isfinite` ở `build_mongo_doc` và `allow_nan=False` ở JSON serializer; (3) Named Volume `kafka_data` + `spark_ckpt_rf_v2` + `startingOffsets="earliest"` + unique index `(transaction_id, model_version)`; (4) Tái sử dụng 1 `MongoClient` & `KafkaProducer`, kiểm `fut.get(timeout=10)` ở cả `producer` lẫn `consumer`, và đo `latency_ms` sau `collect()`; (5) Dashboard bind `127.0.0.1:8501:8501`, chỉ bật `tlsCAFile` khi có TLS, khóa nút xóa DB sau `ALLOW_DB_RESET=true` + checkbox, bọc `PyMongoError` cho cả `find`/`delete_many`; (6) Healthcheck `kafka` dùng `nc -z 127.0.0.1 9092` (không mở JVM phụ), bỏ `pandas` khỏi `producer` (image giảm từ `429 MB` → `219 MB`), mount `./dataset:/app/data:ro`, thêm `.env`/`.idea/` vào `.gitignore`.

---

## 6. Sổ tay Lệnh Docker Hay dùng (Chạy tại `D:\Project\IE212`)

```powershell
# Bật cụm nền (hoặc tạo lại container sau khi sửa docker-compose.yaml)
docker compose up -d

# Xem trạng thái các container (chú ý cột STATUS phải là Up ... healthy)
docker compose ps

# Xem 30 dòng log gần nhất khi 1 service bị lỗi / restart
docker compose logs --tail 30 kafka

# Chạy producer gửi 100 giao dịch demo rồi tự xóa container tạm
docker compose --profile demo run --rm producer

# Kiểm tra kết nối Internet từ trong mạng Airlock (phải báo BI_CHAN_AIRLOCK) và tại alert-worker (EXTERNAL_OK)
docker compose exec mongodb bash -c "timeout 3 bash -c '</dev/tcp/1.1.1.1/443' && echo CO_MANG || echo BI_CHAN_AIRLOCK"
docker compose exec -T alert-worker python -c "import socket; s=socket.create_connection(('1.1.1.1', 443), timeout=3); s.close(); print('EXTERNAL_OK')"

# Kiểm tra lag consumer group của alert-worker
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group alert-worker-v1

# Chạy self-check unit test trong container
docker compose exec -T dashboard python test_dashboard.py
docker compose exec -T consumer-rf-v2 python test_consumer.py
docker compose exec -T alert-worker python test_alert_worker.py
docker compose --profile demo run --rm producer python test_producer.py

# Tạm dừng cụm khi nghỉ (giữ nguyên dữ liệu MongoDB/Kafka/Checkpoint)
docker compose stop

# Reset sạch toàn bộ cụm (xóa cả volume checkpoint để khớp offset Kafka mới)
docker compose down -v

# Tìm mọi chỗ cần thay code/model của 2 thành viên còn lại
Select-String -Path services\*\*.py, docker-compose.yaml -Pattern "TODO\(TEAM-"
```
