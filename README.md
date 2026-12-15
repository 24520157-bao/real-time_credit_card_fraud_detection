# Hệ thống Phát hiện Gian lận Thẻ Tín dụng Thời gian thực (IE212)

Đồ án môn học **IE212 – Công nghệ Dữ liệu lớn (Big Data)** xây dựng hệ thống phát hiện gian lận thẻ tín dụng thời gian thực chạy 100% local trên **Docker Compose**, kết hợp **Apache Kafka (KRaft)**, **Spark Structured Streaming** (Shadow Twin `rf_v2` + `hybrid_v3`), **Circuit Breaker** (`fallback-rule-worker`), **Airlock 2 mạng** (`alert-worker`), **MongoDB 7** và **Streamlit + Plotly Dashboard**.

---

## 1. Kiến trúc hệ thống (Airlock + Shadow Twin + Circuit Breaker)

```mermaid
flowchart LR
    subgraph EXT["Mang ngoai (fraud_external)"]
        TG["Telegram / Discord"]
        USER["Trinh duyet (127.0.0.1:8501)"]
    end

    subgraph INT["Mang cach ly Airlock (fraud_internal, khong Internet)"]
        PROD["producer (profile demo)"]
        KAFKA["kafka (KRaft 3.9.0)"]
        RF["consumer-rf-v2 (Baseline RF)"]
        HYB["consumer-hybrid-v3 (RF + IF + Heartbeat)"]
        FB["fallback-rule-worker (Circuit Breaker)"]
        MONGO["mongodb (transactions_log + service_heartbeats)"]
    end

    subgraph DMZ["Cong giao tiep 2 mang"]
        ALERT["alert-worker (11 truong an toan)"]
        DASH["dashboard (Streamlit + Plotly)"]
    end

    PROD -->|transactions_input| KAFKA
    KAFKA --> RF
    KAFKA --> HYB
    KAFKA --> FB
    RF -->|rf_v2| MONGO
    HYB -->|hybrid_v3 + ALIVE| MONGO
    HYB -->|fraud_alerts| KAFKA
    FB -->|fallback_rules + DEGRADED_MODE| MONGO
    FB -->|fraud_alerts| KAFKA
    KAFKA -->|fraud_alerts| ALERT
    ALERT -->|Khong V1..V28| TG
    MONGO --> DASH
    DASH --> USER
```

### Danh sách dịch vụ & định mức tài nguyên

| Service | Container | Mạng | `cpus` / `mem_limit` | Vai trò |
| :--- | :--- | :--- | :---: | :--- |
| `kafka` | `ie212-kafka` | `fraud_internal` | — / `900m` | Broker Kafka KRaft 3.9.0 (`transactions_input`, `fraud_alerts`) |
| `mongodb` | `ie212-mongodb` | `fraud_internal` | — / `768m` | Lưu `transactions_log` & `service_heartbeats` |
| `consumer-rf-v2` | `ie212-consumer-rf-v2` | `fraud_internal` | `1.5` / `1280m` | Shadow Baseline (Random Forest thuần, không đẩy alert trùng) |
| `consumer-hybrid-v3` | `ie212-consumer-hybrid-v3` | `fraud_internal` | `1.5` / `1280m` | Primary Hybrid (RF + Isolation Forest + heartbeat 3s) |
| `fallback-rule-worker` | `ie212-fallback-rule-worker` | `fraud_internal` | — / `192m` | Circuit Breaker: giám sát heartbeat, tự bật `DEGRADED_MODE` |
| `alert-worker` | `ie212-alert-worker` | `fraud_internal` + `fraud_external` | — / `192m` | Cổng Airlock đọc `fraud_alerts` (11 trường, lọc `V1..V28`) |
| `dashboard` | `ie212-dashboard` | `fraud_internal` + `fraud_external` | — / `512m` | Giao diện Streamlit + Plotly (`127.0.0.1:8501`) |
| `producer` | profile `demo` | `fraud_internal` | — / `384m` | Phát luồng giao dịch `demo` / `zeroday` / `loadtest` |

---

## 2. Cấu trúc thư mục

```text
.
├── docker-compose.yaml
├── .env.example
├── dataset/                    # Tập dữ liệu ULB creditcard.csv & test_stream.csv (không commit)
├── models/                     # Mô hình Spark fraud_rf_v2/, isolation_forest.joblib, threshold.json
├── ml/                         # Huấn luyện Hybrid / Zero-day offline (TV1)
├── images/                     # Biểu đồ đánh giá & ảnh minh họa
├── services/
│   ├── producer/               # Kafka producer (app.py, Dockerfile, test_producer.py)
│   ├── consumer/               # Spark Structured Streaming consumer (RF & Hybrid)
│   ├── fallback_worker/        # Circuit Breaker heuristic thuần Python (DEGRADED_MODE)
│   ├── alert_worker/           # Cổng Airlock 11 trường & notifier Telegram/Discord
│   └── dashboard/              # Streamlit + Plotly + seed_mock_mongo.py
├── 01_Train_Offline_Spark.ipynb
├── 02_Spark_Streaming_Consumer.ipynb
├── 03_Kafka_Transaction_Producer.ipynb
└── 04_Streamlit_Dashboard.ipynb
```

---

## 3. Hướng dẫn chạy nhanh (Quickstart)

1. **Chuẩn bị file biến môi trường** (tùy chọn cấu hình Telegram/Discord trong `.env`):
   ```powershell
   Copy-Item .env.example .env
   ```
   Các biến trong `.env.example`:
   - `ALERT_ENABLED`, `ALERT_INCLUDE_ZERODAY`, `ALERT_COOLDOWN_SEC`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `DISCORD_WEBHOOK_URL`
   - `ALLOW_DB_RESET` (mặc định `false` để khóa nút xóa DB trên Dashboard)
   - `HEARTBEAT_TIMEOUT_SEC` (mặc định `10` giây cho Circuit Breaker)

2. **Khởi động toàn cụm Docker:**
   ```powershell
   docker compose up -d
   docker compose ps
   ```

3. **Mở Dashboard giám sát:** truy cập `http://127.0.0.1:8501`.

---

## 4. Kịch bản Demo, Kiểm thử & Chaos Engineering

### Seed dữ liệu mẫu để kiểm thử UI (không cần chờ stream)
```powershell
docker compose exec -T dashboard python seed_mock_mongo.py --clean
# Hoặc mô phỏng trạng thái DEGRADED_MODE:
docker compose exec -T dashboard python seed_mock_mongo.py --clean --degraded
```

### Phát luồng giao dịch thật qua Kafka
```powershell
# Luồng demo chuẩn
docker compose --profile demo run --rm producer python app.py --mode demo --total 100 --delay 0.2

# Luồng tấn công Zero-day (bắt bởi Isolation Forest trên hybrid_v3)
docker compose --profile demo run --rm producer python app.py --mode zeroday --total 20 --delay 0.4

# Luồng tải cao
docker compose --profile demo run --rm producer python app.py --mode loadtest --total 500 --delay 0.01
```

### Kiểm tra Airlock 2 chiều & Chaos Circuit Breaker
```powershell
# 1. Xác nhận mạng fraud_internal bị chặn Internet, alert-worker ra ngoài được
docker compose exec -T consumer-hybrid-v3 python -c "import socket; socket.create_connection(('1.1.1.1', 443), timeout=3)"
docker compose exec -T fallback-rule-worker python -c "import socket; socket.create_connection(('1.1.1.1', 443), timeout=3)"
docker compose exec -T alert-worker python -c "import socket; s=socket.create_connection(('1.1.1.1', 443), timeout=3); s.close(); print('EXTERNAL_OK')"

# 2. Diễn tập Chaos: ngắt consumer-hybrid-v3 giữa luồng và bật lại
docker stop ie212-consumer-hybrid-v3
docker start ie212-consumer-hybrid-v3
```

### Chạy toàn bộ unit tests trong container
```powershell
docker compose exec -T dashboard python test_dashboard.py
docker compose exec -T fallback-rule-worker python test_fallback_worker.py
docker compose exec -T alert-worker python test_alert_worker.py
docker compose exec -T alert-worker python test_notifier.py
docker compose exec -T consumer-rf-v2 python test_consumer.py
docker compose exec -T consumer-hybrid-v3 python test_hybrid_scorer.py
docker compose --profile demo run --rm producer python test_producer.py
```

---

## 5. Kết quả & Hình ảnh minh họa

- `images/pr_curve.png`: Đường cong PR-AUC đánh giá mô hình offline `fraud_rf_v2`.
- `images/load_test_latency.png`: Biểu đồ độ trễ khi tải thử luồng giao dịch.
- `images/hybrid_comparison.png`: So sánh tỷ lệ phát hiện `rf_v2` vs `hybrid_v3` trên tập Test thật (`82.5%` Recall, `0.443%` OTP trên Normal) và 100 mẫu Zero-day giả lập (`0.0%` vs `100.0%`).

![So sánh RF thuần vs Hybrid](images/hybrid_comparison.png)

<!-- TODO(TEAM-DEMO): Bổ sung ảnh chụp Dashboard Hybrid + DEGRADED_MODE và thông báo Telegram/Discord sau Demo Checklist. -->

---

## 6. Nguồn dữ liệu & Tài nguyên gốc

- **Dataset (Kaggle – ULB Credit Card Fraud Detection):** https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud *(284,807 giao dịch, ~0.172% fraud, 28 đặc trưng PCA `V1`–`V28`, `Time`, `Amount`, `Class`)*.
- **Thư mục Google Drive đồ án:** https://drive.google.com/drive/folders/1N5jGQZYkxwQY4Zq6nex98u6BmKyWruRT?usp=drive_link
