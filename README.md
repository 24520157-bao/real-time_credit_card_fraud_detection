# Phát hiện Bất thường trong Giao dịch Tài chính theo Thời gian thực

> **Đồ án môn học:** Công nghệ Dữ liệu lớn (`IE212`)  
> **Giảng viên hướng dẫn:** TS. Hà Minh Tân  
> **Repository:** https://github.com/24520157-bao/real-time_credit_card_fraud_detection  
> **Kho lưu trữ tài liệu & dữ liệu (Google Drive):** https://drive.google.com/drive/folders/1N5jGQZYkxwQY4Zq6nex98u6BmKyWruRT?usp=drive_link

---

## 1. Thông tin Đồ án & Thành viên Nhóm

| Thông tin | Chi tiết |
| :--- | :--- |
| **Đề tài** | Phát hiện bất thường trong giao dịch tài chính theo thời gian thực *(Real-Time Financial Transaction Anomaly & Credit Card Fraud Detection)* |
| **Môn học** | Công nghệ Dữ liệu lớn – **IE212** |
| **Giảng viên hướng dẫn** | **TS. Hà Minh Tân** |
| **Số lượng thành viên** | **3** |

### Danh sách thành viên & Phân công nhóm

| STT | Họ và tên | MSSV | Vai trò & Phụ trách chính |
| :---: | :--- | :---: | :--- |
| 1 | *Huỳnh Đặng Nhật Bảo* | *24520157* | Mô hình Hybrid ML (`Isolation Forest` + `HybridScorer`), đánh giá Zero-day, Kafka Producer 3 chế độ |
| 2 | *Phạm Thu Hà* | *24520431* | Spark Structured Streaming Consumer (`rf_v2` / `hybrid_v3` + Heartbeat), `AlertNotifier` (Discord Webhook) |
| 3 | *Đỗ Lê Huỳnh Hương* | *24520641* | Hạ tầng Docker Compose & Airlock 2 mạng, Circuit Breaker (`fallback-rule-worker`), Dashboard Streamlit + Plotly, tích hợp hệ thống |

---

## 2. Lí do đề tài

Sự phát triển mạnh mẽ của thương mại điện tử, ngân hàng số và thanh toán không tiền mặt kéo theo khối lượng giao dịch tài chính tăng trưởng theo cấp số nhân, đồng thời làm gia tăng nhanh chóng các hình thức gian lận thẻ tín dụng tinh vi. Với các tổ chức tài chính, phát hiện chậm chỉ vài phút cũng có thể gây thất thoát lớn và làm suy giảm niềm tin khách hàng.

Đề tài hướng tới giải quyết **3 bài toán kỹ thuật cốt lõi** trong thực tế Big Data & AI:

1. **Dữ liệu mất cân bằng cực độ (Extreme Class Imbalance):** Giao dịch gian lận chỉ chiếm **~0.172%** tổng số giao dịch. Các mô hình tối ưu theo Accuracy thông thường sẽ bỏ sót phần lớn ca gian lận; hệ thống cần kết hợp trọng số lớp (`weightCol`), đánh giá bằng **PR-AUC** và tinh chỉnh ngưỡng phân loại theo **F1-Score**.
2. **Yêu cầu xử lý và cảnh báo thời gian thực (Low-Latency Real-Time Pipeline):** Hậu kiểm theo lô (batch) cuối ngày không còn đáp ứng yêu cầu chặn giao dịch kịp thời. Hệ thống cần kiến trúc hướng sự kiện (Event-Driven Streaming) với **Apache Kafka** và **Spark Structured Streaming** để chấm điểm ngay khi giao dịch phát sinh và đẩy cảnh báo tức thời qua **Discord Webhook**.
3. **Gian lận kiểu mới (Zero-day Fraud) & Tính sẵn sàng vận hành:** Mô hình học có giám sát (Supervised) chỉ mạnh trên các mẫu gian lận đã từng thấy trong tập train. Kết hợp thêm mô hình học không giám sát (**Isolation Forest**) chạy song song giúp phát hiện các biến thể tấn công chưa từng xuất hiện; đồng thời kiến trúc đóng gói **Docker** kết hợp cách ly mạng **Airlock** và cơ chế dự phòng **Circuit Breaker** đưa hệ thống tiệm cận chuẩn triển khai thực tế.

**Tiềm năng ứng dụng:** Kiến trúc phân tầng rủi ro (`ALLOW` / `SEND_OTP` / `BLOCK_CARD`), cảnh báo tức thời và chuyển mạch dự phòng có thể áp dụng trực tiếp cho hệ thống giám sát rủi ro của ngân hàng, cổng thanh toán điện tử và ví số.

---

## 3. Bối cảnh Bộ dữ liệu (Dataset)

- **Nguồn dữ liệu:** [Credit Card Fraud Detection – ULB Machine Learning Group (Kaggle)](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud)
- **Quy mô & đặc điểm:**
  - Tổng cộng **284,807** giao dịch thẻ tín dụng phát sinh trong 2 ngày (tháng 09/2013, chủ thẻ châu Âu).
  - Gồm **492** giao dịch gian lận (**0.1727%**) và **284,315** giao dịch hợp lệ — tỷ lệ mất cân bằng toàn tập xấp xỉ **578 : 1** (trên tập train 80% là **552.06 : 1**).
- **Cấu trúc 31 cột:**
  - `V1` – `V28`: 28 đặc trưng số đã được ẩn danh bằng phép biến đổi **PCA** nhằm bảo vệ dữ liệu nhạy cảm của chủ thẻ.
  - `Time`: Số giây tính từ giao dịch đầu tiên trong tập dữ liệu *(được thử nghiệm và loại bỏ khỏi tập đặc trưng chính để tránh overfitting theo trục thời gian, giữ lại đúng 29 đặc trưng `V1..V28` + `Amount`)*.
  - `Amount`: Giá trị giao dịch (được chuẩn hóa bằng `StandardScaler`).
  - `Class`: Nhãn mục tiêu (`0`: Hợp lệ, `1`: Gian lận).
- **Chiến lược phân chia dữ liệu chống rò rỉ (No Data Leakage):**
  - Chia phân tầng (Stratified) **80% Train / 20% Test** (`seed=42`) → tập `dataset/test_stream.csv` gồm **56,946** giao dịch (**80** ca gian lận) chỉ dùng đánh giá cuối cùng và giả lập luồng streaming.
  - Tách tiếp **85% Fit / 15% Validation** từ tập Train để so sánh mô hình (`LR`, `RF`, `GBT`), tối ưu siêu tham số và chọn ngưỡng quyết định (`threshold` cho RF và `anomaly_threshold` cho Isolation Forest).
  - Khi huấn luyện `Isolation Forest` (`ml/train_isolation_forest.py`), toàn bộ các bản ghi trùng khóa với `test_stream.csv` đều bị lọc bỏ trước khi tách tập và chỉ dùng mẫu hợp lệ (`Class == 0`) để fit.

---

## 4. Mục tiêu & Phạm vi Đồ án

### Mục tiêu
1. Xây dựng pipeline huấn luyện học máy phân tán trên **PySpark MLlib**, xử lý mất cân bằng dữ liệu, so sánh thực nghiệm nhiều họ mô hình (`Logistic Regression`, `Random Forest`, `GBT`) và tối ưu ngưỡng theo **PR-AUC / F1-Score**.
2. Thiết kế và vận hành hoàn chỉnh luồng xử lý giao dịch thời gian thực (**Kafka → Spark Structured Streaming → MongoDB → Dashboard**) đảm bảo chịu tải, không mất và không trùng bản ghi.
3. Mở rộng hệ thống theo **3 hướng**:
   - **Phát hiện Zero-day Fraud** bằng kiến trúc **Hybrid** (`Random Forest` + `Isolation Forest`) và đối chiếu trực tiếp **Shadow Twin**.
   - **Cảnh báo tức thời qua Discord Webhook** với cơ chế gom batch, cooldown và lọc dữ liệu nhạy cảm.
   - **Đóng gói hoàn chỉnh bằng Docker Compose** với mạng cách ly **Airlock** và cơ chế chịu lỗi **Circuit Breaker**.

### Phạm vi triển khai
- **Giai đoạn đầu (Nền tảng — Google Colab):** 4 notebook (`01` → `04`) triển khai end-to-end từ tiền xử lý, huấn luyện mô hình phân tán đến streaming qua **Aiven Kafka**, lưu trữ **MongoDB Atlas** và giám sát qua **Streamlit + Cloudflare Tunnel**.
- **Giai đoạn phát triển thêm (Mở rộng — Local-First Docker Compose):** Đóng gói 8 microservice chạy độc lập 100% trên Docker Compose, bổ sung mô hình Hybrid Zero-day (`hybrid_v3`), Shadow Twin (`rf_v2` vs `hybrid_v3`), `alert-worker` bắn Discord Webhook qua Airlock 11 trường an toàn, và `fallback-rule-worker` dự phòng khi Spark gặp sự cố.

---

## 5. Công nghệ sử dụng

- **Apache Spark (`PySpark`, MLlib, Structured Streaming):** Huấn luyện mô hình phân tán (`LR`, `RF`, `GBT`) và suy luận trên luồng giao dịch thời gian thực.
- **Scikit-learn (`Isolation Forest`, `StandardScaler`), `joblib`:** Phát hiện bất thường không giám sát chạy song song với RF để bắt Zero-day Fraud.
- **Apache Kafka (Aiven Kafka & Kafka KRaft 3.9.0), `kafka-python`:** Truyền tải luồng giao dịch đầu vào và luồng cảnh báo gian lận.
- **MongoDB (MongoDB Atlas & MongoDB 7), `pymongo`:** Lưu trữ nhật ký giao dịch và trạng thái heartbeat của dịch vụ.
- **Discord Webhook:** Gửi cảnh báo tức thời theo batch khi phát hiện giao dịch rủi ro cao hoặc Zero-day.
- **Streamlit, Plotly & Cloudflare Tunnel:** Xây dựng Dashboard trực quan hóa KPI, đối chiếu Shadow Twin và giám sát hệ thống.
- **Google Colab & Google Drive:** Môi trường thực thi 4 notebook và lưu trữ dữ liệu, mô hình ở giai đoạn đầu.
- **Docker & Docker Compose:** Đóng gói toàn bộ 8 dịch vụ, phân tách mạng cách ly Airlock và vận hành cục bộ.

---

## 6. Phương pháp & Pipeline triển khai

Hệ thống được xây dựng theo lộ trình **2 giai đoạn kế thừa liên tục**:

### 6.1. Giai đoạn đầu: Pipeline Nền tảng (`dataset → model → truyền bắt`, 4 Notebook `01` – `04`)

Ở giai đoạn đầu, nhóm xây dựng trọn vẹn luồng từ dữ liệu thô đến giám sát trực tuyến trên **Google Colab**, sử dụng **Google Drive** làm kho lưu trữ, **Aiven Kafka** làm hàng đợi trung gian, **MongoDB Atlas** lưu kết quả và **Streamlit + Cloudflare Tunnel** hiển thị trực tuyến:

- **`01_Train_Offline_Spark.ipynb` (Stage 1 – Offline Training):**
  - Đọc `creditcard.csv`, chia phân tầng 80/20 (`seed=42`) xuất `dataset/test_stream.csv` (56,946 dòng, 80 fraud).
  - Tính trọng số phạt lớp mất cân bằng (`weight ≈ 552.06` và biến thể mềm `weight_sqrt = sqrt(weight)`), tách tiếp 85/15 Train/Validation (`seed=7`).
  - Xây dựng Spark MLlib `Pipeline` (bỏ `Time`): `VectorAssembler(Amount)` → `StandardScaler` → `VectorAssembler(V1..V28, scaled_ta)` → Classifier.
  - So sánh 6 cấu hình (`LR`, `RF`, `GBT`), tinh chỉnh `maxDepth ∈ {6, 10, 14}` bằng 3-fold `CrossValidator` theo `areaUnderPR`, chọn ngưỡng tối ưu F1 trên Validation (`threshold = 0.3094`), đánh giá 1 lần duy nhất trên Test (kèm Bootstrap 95% CI) rồi xuất `models/fraud_rf_v2` và `models/threshold.json`.
- **`03_Kafka_Transaction_Producer.ipynb` (Stage 2 – Ingestion & Load Test):**
  - Đọc `test_stream.csv`, phát luồng Demo (100 GD: 15 fraud + 85 legit) hoặc bài thử tải (50 / 200 / 500 / max TPS, `linger_ms=20`, `batch_size=64KB`) lên topic `transactions_input` của Aiven Kafka qua SSL/mTLS, đồng thời đối chiếu MongoDB Atlas để đo độ trễ end-to-end (`p50/p95/p99`).
- **`02_Spark_Streaming_Consumer.ipynb` (Stage 2 – Real-time Inference):**
  - Chuyển chứng chỉ PEM → `PKCS12`/`JKS`, đọc stream từ Aiven Kafka (`startingOffsets=latest`, `maxOffsetsPerTrigger=5000`, `trigger=1s`, có `checkpointLocation`), lọc bản tin lỗi bằng `dropna`, suy luận bằng `fraud_rf_v2` theo ngưỡng `0.3094`.
  - Ghi song song Dual Sink ở mức Executor (`foreachPartition`, không `collect` về Driver): **Sink 1** ghi `bulk_write upsert` (unique `transaction_id`, index `processed_at: -1`) vào MongoDB Atlas; **Sink 2** đẩy kết quả sang topic `transactions_output` trên Aiven Kafka.
- **`04_Streamlit_Dashboard.ipynb` (Stage 2 – Real-time Monitoring):**
  - Truy vấn MongoDB Atlas, hiển thị top 100 giao dịch gần nhất, tự làm mới mỗi 2 giây, hỗ trợ lọc `run_id` và public qua **Cloudflare Quick Tunnel**.

#### Sơ đồ Pipeline Giai đoạn đầu (Stage 1 Offline Training & Stage 2 Cloud Streaming)

```mermaid
flowchart TB
    subgraph S1["Stage 1: Offline Training (01_Train_Offline_Spark.ipynb — Google Colab + PySpark MLlib)"]
        direction TB
        DS[("Kaggle CSV<br/>creditcard.csv<br/>284,807 giao dich<br/>Fraud: ~0.172%")]
        SPLIT["Spark DataFrame<br/>Stratified Split 80/20 (seed=42)<br/>+ tinh Class Weight<br/>(weight ≈ 552.06)"]
        VAL["Chia Train/Val 85/15 (seed=7)<br/>+ tinh bien the<br/>weight_sqrt = sqrt(weight)"]
        PIPE["Spark MLlib Pipeline (bo Time)<br/>VectorAssembler(Amount) → StandardScaler<br/>→ VectorAssembler(V1..V28, scaled_ta)"]
        CV["So sanh 6 cau hinh (LR, RF, GBT)<br/>+ 3-fold CrossValidator (PR-AUC)<br/>Chon RF: numTrees=100,<br/>maxDepth=14, weightCol=weight_sqrt"]
        EVAL["Tim nguong F1 toi uu tren val_df (0.3094)<br/>& danh gia 1 lan tren test_df<br/>PR-AUC=0.8308 | F1=0.8199<br/>Bootstrap 95% CI"]

        DS --> SPLIT
        SPLIT --> VAL
        VAL --> PIPE
        PIPE --> CV
        CV --> EVAL
    end

    subgraph GD["Google Drive / Kho luu tru dung chung (IE212/)"]
        direction LR
        TESTCSV[("dataset/test_stream.csv<br/>56,946 dong (80 fraud)")]
        AIVEN_CERT[("aiven/<br/>ca.pem, service.cert,<br/>service.key")]
        RF_MODEL[("models/fraud_rf_v2<br/>PipelineModel da luu")]
        THR_JSON[("models/threshold.json<br/>threshold = 0.3094")]
    end

    SPLIT -->|"20% Test"| TESTCSV
    CV --> RF_MODEL
    EVAL --> THR_JSON

    subgraph S2["Stage 2: Real-time Streaming & Monitoring (Aiven Kafka + MongoDB Atlas + Streamlit)"]
        direction TB
        PROD["Kafka Producer<br/>(03_Kafka_Transaction_Producer.ipynb)<br/>Demo 100 GD (15 fraud, 85 legit)<br/>& Load Test 50 / 200 / 500 / max TPS"]
        KAFKA_IN["Aiven Kafka (SSL/mTLS)<br/>Topic: transactions_input<br/>(29 dac trung + metadata)"]
        STREAM["Spark Structured Streaming<br/>(02_Spark_Streaming_Consumer.ipynb)<br/>PKCS12/JKS | maxOffsetsPerTrigger=5000<br/>Load fraud_rf_v2 + threshold.json<br/>dropna | trigger=1s | Checkpoint | foreachPartition"]
        MONGO[("Dual Sink 1: MongoDB Atlas<br/>fraud_detection_db.transactions_log<br/>bulk_write upsert (unique transaction_id)<br/>index processed_at desc")]
        KAFKA_OUT["Dual Sink 2: Aiven Kafka (SSL/mTLS)<br/>Topic: transactions_output<br/>(Ket qua & canh bao streaming)"]
        DASH["Streamlit Dashboard (Port 8501)<br/>(04_Streamlit_Dashboard.ipynb)<br/>MongoDB $group Aggregation (KPIs)<br/>Top 100 GD | Auto-refresh 2s | Loc run_id"]
        CF(["Cloudflare Quick Tunnel<br/>Public Dashboard<br/>trycloudflare.com"])

        PROD --> KAFKA_IN
        KAFKA_IN --> STREAM
        STREAM -->|"Sink 1"| MONGO
        STREAM -->|"Sink 2"| KAFKA_OUT
        MONGO -->|"Aggregation + Top 100"| DASH
        DASH --> CF
        MONGO -.->|"Do latency end-to-end (p50/p95/p99)"| PROD
    end

    TESTCSV --> PROD
    AIVEN_CERT -.->|"SSL/mTLS"| PROD
    AIVEN_CERT -.->|"openssl/keytool"| STREAM
    RF_MODEL -.->|"PipelineModel.load()"| STREAM
    THR_JSON -.->|"Threshold = 0.3094"| STREAM
```

---

### 6.2. Giai đoạn phát triển thêm

Từ nền tảng Giai đoạn đầu, nhóm phát triển mở rộng theo **3 hướng trọng tâm** nhằm khắc phục hạn chế của mô hình thuần giám sát, tăng tốc độ phản ứng sự cố và hoàn thiện khả năng triển khai đóng gói:

#### Hướng 1 — Phát hiện gian lận kiểu mới (Zero-day Fraud) bằng Mô hình Hybrid (`RF + Isolation Forest`) & Shadow Twin
- **Động cơ:** Mô hình có giám sát (`fraud_rf_v2`) đạt hiệu quả cao trên các mẫu gian lận đã biết nhưng có thể bỏ sót hoàn toàn các kịch bản tấn công kiểu mới (Zero-day) tác động lên các chiều đặc trưng ít xuất hiện trong tập train.
- **Thiết kế mô hình không giám sát (`ml/train_isolation_forest.py`):**
  - Sử dụng `Pipeline([StandardScaler(), IsolationForest(n_estimators=200, max_samples=256, contamination="auto", random_state=42)])` trên cùng 29 đặc trưng `V1..V28, Amount`.
  - Lọc bỏ toàn bộ các dòng trùng `test_stream.csv`, chia phân tầng 85/15 và **chỉ huấn luyện trên giao dịch hợp lệ (`Class == 0`)**.
  - Tính điểm bất thường `anomaly_score = -pipe.score_samples(X)` trong khoảng `(0, 1]`; chọn ngưỡng `anomaly_threshold = 0.609830` tại **phân vị 99.5%** của tập Validation hợp lệ (giữ tỷ lệ báo nhầm Validation FPR ≈ **0.5%**).
- **Cơ chế chấm điểm kết hợp 3 tầng rủi ro (`services/consumer/hybrid_scorer.py`):**

| Tầng rủi ro (`risk_tier`) | Điều kiện quyết định | Trạng thái (`status`) | Hành động khuyến nghị (`recommended_action`) |
| :---: | :--- | :---: | :---: |
| **`HIGH`** | `fraud_score >= 0.3094` | `FRAUD` | `BLOCK_CARD` (Khóa thẻ tạm thời) |
| **`MEDIUM_ZERODAY`** | `fraud_score < 0.3094` và `anomaly_score >= 0.6098` | `SUSPICIOUS_ZERODAY` | `SEND_OTP` (Gửi mã OTP xác minh) |
| **`LOW`** | Dưới cả 2 ngưỡng | `LEGIT` | `ALLOW` (Cho phép giao dịch) |

- **Kiểm chứng Zero-day & Shadow Twin:**
  - Bộ sinh mẫu tấn công giả lập (`services/producer/zeroday.py`) giữ nguyên 11 chiều cây RF hay phân tách (`V1, V3, V4, V7, V9, V10, V11, V12, V14, V16, V17`), làm nhiễu 17 chiều còn lại (`±[4.5, 8.5]`) và đẩy `Amount` tăng 15–30x trung vị (`≤ $15,000`).
  - Triển khai **Shadow Twin**: chạy song song `consumer-rf-v2` (Baseline) và `consumer-hybrid-v3` (Primary Hybrid) trên cùng topic Kafka `transactions_input`, ghi vào cùng collection `transactions_log` phân biệt qua Unique Compound Index `(transaction_id, model_version)` để đối chiếu trực tiếp trên Dashboard.

#### Hướng 2 — Tích hợp Discord Webhook bắn Cảnh báo Tức thời
- Thay vì chỉ theo dõi thủ công trên Dashboard, nhóm xây dựng microservice riêng **`alert-worker`** (`services/alert_worker/app.py`, `notifier.py`) lắng nghe topic `fraud_alerts`.
- **Cơ chế thông minh chống ngập cảnh báo (Alert Fatigue):**
  - Gom cảnh báo theo micro-batch (hiển thị số lượng `HIGH` / `MEDIUM_ZERODAY`, tổng số tiền rủi ro và Top 5 giao dịch nguy hiểm nhất kèm điểm `RF` / `IF`, độ trễ xử lý và hành động `BLOCK_CARD` / `SEND_OTP`).
  - Hỗ trợ `ALERT_COOLDOWN_SEC` (mặc định `10s`), chống gửi trùng bằng LRU dedup `(transaction_id, model_version)` và gắn nhãn `[DEGRADED_MODE]` khi cảnh báo đến từ hệ thống dự phòng.
- **Cổng lọc bảo mật Airlock 11 trường an toàn:** Hàm `parse_alert()` chỉ cho phép đi qua đúng 11 trường metadata (`transaction_id`, `run_id`, `model_version`, `amount`, `fraud_score`, `anomaly_score`, `risk_tier`, `recommended_action`, `degraded_mode`, `latency_ms`, `event_timestamp`), chặn hoàn toàn `V1..V28`, giá trị `NaN`/`Infinity` và không để lộ dữ liệu nhạy cảm ra Internet.

#### Hướng 3 — Đóng gói Docker Compose & Kiến trúc Triển khai Local-First (Airlock + Circuit Breaker)
- Toàn bộ hệ thống được đóng gói thành **8 container** trong [`docker-compose.yaml`](docker-compose.yaml), khởi chạy 1 lệnh `docker compose up -d` trong quỹ tài nguyên ~**5.5 GB RAM** (tương thích máy cá nhân 16 GB RAM / WSL2 ~7.5 GB).
- **Cách ly mạng Airlock 2 chiều:**
  - `fraud_internal` (`internal: true`, cắt hoàn toàn Internet): chứa `kafka` (KRaft 3.9.0), `mongodb` (MongoDB 7), `producer`, `consumer-rf-v2`, `consumer-hybrid-v3`, `fallback-rule-worker`.
  - `fraud_external` (DMZ có Internet): chỉ gắn cho `alert-worker` (đẩy Discord Webhook) và `dashboard` (`127.0.0.1:8501`).
- **Chịu lỗi tự động Circuit Breaker (`fallback-rule-worker`):**
  - `consumer-hybrid-v3` ghi heartbeat định kỳ mỗi **3 giây** vào collection `service_heartbeats`.
  - `fallback-rule-worker` kiểm tra mỗi **2 giây** (timeout mặc định **10 giây**, startup grace **45 giây** khi Spark khởi động). Khi `consumer-hybrid-v3` bị dừng hoặc gặp sự cố, worker tự động bật **`DEGRADED_MODE`**, tiếp nhận luồng giao dịch từ Kafka, chấm điểm bằng tập luật heuristic thuần Python (`|V14|`, `|V17|`, `|V12|`, `Amount`, số chiều outlier `|V_i| >= 5.0`), ghi MongoDB và đẩy cảnh báo `[DEGRADED_MODE]` sang `fraud_alerts`.
  - Khi `consumer-hybrid-v3` khởi động lại, hệ thống tự hồi phục về chế độ bình thường (`NORMAL`) với **0 mất, 0 trùng** nhờ Spark Checkpoint + Unique Compound Index.

#### Sơ đồ Kiến trúc Triển khai Giai đoạn 2 (Docker Compose — Airlock + Shadow Twin + Circuit Breaker)

```mermaid
flowchart LR
    subgraph EXT["Mang ngoai (fraud_external — Internet / Host)"]
        DC["Discord Webhook"]
        USER["Trinh duyet nguoi dung<br/>(http://127.0.0.1:8501)"]
    end

    subgraph INT["Mang cach ly Airlock (fraud_internal — internal: true, khong Internet)"]
        PROD["producer (profile: demo)<br/>demo / zeroday / loadtest"]
        KAFKA["kafka (Apache Kafka KRaft 3.9.0)<br/>transactions_input | fraud_alerts"]
        RF["consumer-rf-v2<br/>Shadow Baseline (Spark RF)"]
        HYB["consumer-hybrid-v3<br/>Primary Hybrid (Spark RF + IF + Heartbeat 3s)"]
        FB["fallback-rule-worker<br/>Circuit Breaker (Heuristic DEGRADED_MODE)"]
        MONGO[("mongodb (MongoDB 7)<br/>transactions_log + service_heartbeats")]
    end

    subgraph DMZ["Cong giao tiep 2 mang (DMZ)"]
        ALERT["alert-worker<br/>Loc Airlock 11 truong an toan + Batch/Cooldown"]
        DASH["dashboard<br/>Streamlit + Plotly"]
    end

    PROD -->|"transactions_input"| KAFKA
    KAFKA --> RF
    KAFKA --> HYB
    KAFKA --> FB
    RF -->|"model_version=rf_v2"| MONGO
    HYB -->|"model_version=hybrid_v3 + ALIVE"| MONGO
    HYB -->|"fraud_alerts"| KAFKA
    FB -->|"fallback_rules + DEGRADED_MODE"| MONGO
    FB -->|"fraud_alerts [DEGRADED_MODE]"| KAFKA
    KAFKA -->|"fraud_alerts"| ALERT
    ALERT -->|"Khong V1..V28"| DC
    MONGO --> DASH
    DASH --> USER
```

### 6.3. Hợp đồng Dữ liệu Chung (Shared Contract)

- **MongoDB `transactions_log`:** Dùng Unique Compound Index `(transaction_id, model_version)` để chống trùng và lưu song song kết quả `rf_v2`, `hybrid_v3`, `fallback_rules` (19 trường chuẩn; Dashboard ưu tiên `hybrid_v3 > fallback_rules > rf_v2`).
- **MongoDB `service_heartbeats`:** Theo dõi trạng thái `consumer-hybrid-v3` (ghi mỗi 3s, timeout 10s, grace 45s) và chế độ `STANDBY` / `DEGRADED_MODE` của `fallback-rule-worker` (ghi mỗi 2s).
- **Kafka Airlock `fraud_alerts`:** Chỉ cho phép 11 trường metadata an toàn (`transaction_id`, `run_id`, `model_version`, `amount`, `fraud_score`, `anomaly_score`, `risk_tier`, `recommended_action`, `degraded_mode`, `latency_ms`, `event_timestamp`), chặn `V1..V28` và `NaN`/`Infinity`.
- **Cấu hình chốt:** Ngưỡng `threshold = 0.3094`, `anomaly_threshold = 0.6098` (`models/threshold.json`); Consumer dùng `pyspark==4.0.5`, `scikit-learn==1.9.1`, `joblib==1.6.0`; biến cảnh báo & timeout cấu hình trong `.env.example`.

---

## 7. Kết quả đạt được & Thông số thực nghiệm

### 7.1. Kết quả huấn luyện Offline & So sánh mô hình (Giai đoạn 1 — PySpark MLlib)

#### So sánh 6 cấu hình mô hình trên tập Validation (ngưỡng mặc định `0.5`)

| Cấu hình mô hình | `val_PR_AUC` | TP | FP | FN | TN | Precision | Recall | F1-Score |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `LR \| có Time \| weight` | 0.6081 | 48 | 443 | 8 | 33,575 | 0.0978 | 0.8571 | 0.1755 |
| `LR \| bỏ Time \| weight` | 0.6089 | 48 | 443 | 8 | 33,575 | 0.0978 | 0.8571 | 0.1755 |
| `RF \| có Time \| weight` | 0.8173 | 45 | 11 | 11 | 34,007 | 0.8036 | 0.8036 | 0.8036 |
| `RF \| bỏ Time \| weight` | 0.8048 | 45 | 15 | 11 | 34,003 | 0.7500 | 0.8036 | 0.7759 |
| **`RF \| bỏ Time \| sqrt(weight)`** | **0.8283** | **42** | **7** | **14** | **34,011** | **0.8571** | **0.7500** | **0.8000** |
| `GBT \| bỏ Time \| sqrt(weight)` | 0.7572 | 44 | 12 | 12 | 34,006 | 0.7857 | 0.7857 | 0.7857 |

- **Tinh chỉnh siêu tham số (`3-fold CrossValidator` theo PR-AUC trên `RF | bỏ Time | sqrt(weight)`, `numTrees=100`):**
  - `maxDepth = 6`: PR-AUC TB = `0.8127`
  - `maxDepth = 10`: PR-AUC TB = `0.8296`
  - **`maxDepth = 14` (Chọn):** PR-AUC TB = **`0.8338`**
- **Đánh giá cuối cùng trên tập Test độc lập (`test_stream.csv`: 56,946 GD, 80 Fraud):**
  - Tại ngưỡng mặc định `0.500`: `TP=62, FP=5, FN=18` → Precision = `92.54%`, Recall = `77.50%`, F1 = `0.8435`.
  - Tại ngưỡng tối ưu F1 trên Validation **`threshold = 0.3094`**: `TP=66, FP=15, FN=14` → Precision = **`81.48%`**, Recall = **`82.50%`**, F1 = **`0.8199`**.
  - **Test PR-AUC = `0.8308`** *(Bootstrap 95% CI: `[0.754, 0.886]` | F1 95% CI: `[0.745, 0.865]`)*.
  - **Top 5 đặc trưng quan trọng nhất:** `V14` (`0.2163`), `V17` (`0.1512`), `V10` (`0.1091`), `V12` (`0.0996`), `V11` (`0.0860`).

![Đường cong Precision-Recall trên tập Validation](images/pr_curve.png)

---

### 7.2. Kết quả thử tải Streaming (Giai đoạn 1 — Aiven Kafka + Colab + MongoDB Atlas)

Mỗi bài thử gửi liên tục **500 giao dịch** qua Aiven Kafka (SSL/mTLS) vào Spark Structured Streaming (`trigger=1s`) và đối chiếu kết quả trên MongoDB Atlas:

| Tốc độ mục tiêu (`target_rate`) | Đã gửi (`sent`) | Đã nhận (`received`) | Mất gói (`lost`) | Thông lượng (`TPS`) | Độ trễ `p50` (ms) | Độ trễ `p95` (ms) | Độ trễ `p99` (ms) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 50 TPS | 500 | 500 | **0** | 31.8 | 9,248.0 | 13,738.0 | 14,138.0 |
| 200 TPS | 500 | 500 | **0** | **62.2** | **6,788.0** | **7,911.0** | **8,011.0** |
| 500 TPS | 500 | 500 | **0** | 59.3 | 7,930.0 | 8,379.0 | 8,419.0 |
| `max` | 500 | 500 | **0** | 60.9 | 8,166.0 | 8,210.0 | 8,211.0 |

![Biểu đồ độ trễ end-to-end theo tốc độ gửi](images/load_test_latency.png)

---

### 7.3. Kết quả phát hiện Zero-day Fraud: RF thuần (`rf_v2`) vs Hybrid (`hybrid_v3`)

#### Đánh giá Offline (`python -m ml.evaluate_hybrid`)
- **Tập Known Fraud (`test_stream.csv`, 80 mẫu):** Cả `rf_v2` và `hybrid_v3` đều giữ nguyên Recall **82.5%** (`66/80`).
- **Tập Synthetic Zero-day (100 mẫu tấn công chưa từng thấy):** `rf_v2` chỉ đạt **0.0%** (`0/100`), trong khi `hybrid_v3` (nhờ tầng `Isolation Forest`, ngưỡng `0.610`) phát hiện **100.0%** (`100/100`) và gắn cờ `MEDIUM_ZERODAY` (`SEND_OTP`).

![So sánh tỷ lệ phát hiện và phân bố 2 chiều RF vs Hybrid](images/hybrid_comparison.png)

#### Đối chiếu trực tuyến Shadow Twin trên cụm Docker Compose (`120` giao dịch: `demo` 100 + `zeroday` 20)

| Phiên bản mô hình | Tổng GD | `HIGH` | `MEDIUM_ZERODAY` | Precision (%) | Recall (%) | Độ trễ TB (ms) | `p95` (ms) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `rf_v2` *(Baseline RF thuần)* | 120 | 13 | 0 | 100.00% | 28.89% | 2,440.3 | 5,908.0 |
| **`hybrid_v3` *(RF + Isolation Forest)*** | **120** | **13** | **30** | **100.00%** | **95.56%** | **2,721.4** | **6,606.0** |

> **Nhận xét:** Chạy trực tiếp trên luồng Docker cục bộ, `hybrid_v3` bắt thêm **+30 ca Zero-day** so với `rf_v2` (tổng cờ rủi ro **43 vs 13**), nâng Recall từ **28.89%** lên **95.56%** trong khi vẫn giữ **Precision 100%** và chỉ tăng thêm ~**281 ms** độ trễ trung bình.

![Bảng đối chiếu Shadow Twin trên Dashboard](images/shadow_twin.jpg)

![Biểu đồ Scatter 2D trực tuyến giữa RF fraud_score và IF anomaly_score](images/demo_dashboard_hybrid.png)

---

### 7.4. Kết quả Cảnh báo Tức thời (Discord Webhook) & Chịu lỗi (Circuit Breaker `DEGRADED_MODE`)

- **Discord Webhook Alerting (`alert-worker`):** Tự động gom batch các giao dịch `HIGH` và `MEDIUM_ZERODAY`, hiển thị rõ mã giao dịch, số tiền, điểm `RF`/`IF`, độ trễ (`~1,404 ms` cho cảnh báo đơn) và khuyến nghị `BLOCK_CARD` / `SEND_OTP` mà không rò rỉ đặc trưng `V1..V28`.

![Thông báo cảnh báo gian lận và Zero-day gửi về Discord Webhook](images/demo_alert_notification.jpg)

- **Diễn tập Chaos Engineering (`docker stop ie212-consumer-hybrid-v3`):** Khi mô phỏng sự cố tắt container Spark Hybrid giữa luồng, `fallback-rule-worker` phát hiện mất heartbeat và kích hoạt ngay **`DEGRADED_MODE`** (hiển thị banner đỏ trên Dashboard, xử lý liên tục 240 GD với độ trễ trung bình **1,591 ms**), sau đó tự động hồi phục về `NORMAL` khi `consumer-hybrid-v3` khởi động lại.

![Giao diện Dashboard khi hệ thống tự chuyển sang DEGRADED_MODE](images/demo_degraded_mode.png)

---

## 8. Tiến độ triển khai

1. **Tiền xử lý & Huấn luyện mô hình nền tảng:** Chia tập dữ liệu phân tầng chống rò rỉ, so sánh `LR`/`RF`/`GBT` trên PySpark MLlib và chọn `fraud_rf_v2` (`PR-AUC 0.8308`, ngưỡng `0.3094`).
2. **Xây dựng luồng Streaming & Dashboard trên Colab:** Hoàn thiện 4 notebook (`01`–`04`) kết nối Aiven Kafka, Spark Structured Streaming, MongoDB Atlas và Streamlit + Cloudflare Tunnel, đạt `0` mất gói khi thử tải.
3. **Phát triển mô hình Hybrid Zero-day:** Huấn luyện `Isolation Forest` trên giao dịch hợp lệ, kết hợp `HybridScorer` 3 tầng rủi ro và đối chiếu Shadow Twin (`rf_v2` vs `hybrid_v3`) nâng Recall lên `95.56%`.
4. **Tích hợp cảnh báo Discord & Cổng Airlock:** Xây dựng `alert-worker` gom batch, giới hạn tần suất (cooldown) và lọc 11 trường an toàn (chặn `V1..V28`) trước khi gửi cảnh báo tức thời.
5. **Đóng gói Docker Compose & Kiểm thử chịu lỗi:** Đóng gói 8 dịch vụ chạy cục bộ với 2 mạng cách ly Airlock, bổ sung `fallback-rule-worker` dự phòng khi Spark gặp sự cố và hoàn tất kiểm thử demo.
6. **Hoàn thiện tài liệu & nộp bài *(đã hoàn thiện)*:** Hoàn tất tài liệu dự án, báo cáo và slide thuyết trình, đồng bộ lên GitHub và Google Drive.

---

## 9. Cấu trúc Repository & Cách sử dụng

### Cấu trúc thư mục

```text
.
├── docker-compose.yaml                  # Cấu hình 8 dịch vụ Docker (Airlock + Shadow Twin + Circuit Breaker)
├── .env.example                         # Mẫu biến môi trường (Discord Webhook, timeout, khóa xóa DB)
├── dataset/                             # creditcard.csv & test_stream.csv (tải từ Drive/Kaggle, không commit)
├── models/
│   ├── fraud_rf_v2/                     # Spark PipelineModel (Random Forest)
│   ├── isolation_forest.joblib          # Scikit-learn Pipeline (StandardScaler + IsolationForest)
│   └── threshold.json                   # Ngưỡng RF (0.3094), IF (0.6098) và danh sách 29 đặc trưng
├── ml/
│   ├── train_isolation_forest.py        # Huấn luyện Isolation Forest & chọn anomaly_threshold (99.5%)
│   └── evaluate_hybrid.py               # So sánh RF vs Hybrid và xuất images/hybrid_comparison.png
├── images/                              # Biểu đồ đánh giá & ảnh chụp demo thực nghiệm
├── services/
│   ├── producer/                        # Kafka Producer 3 chế độ (demo, zeroday, loadtest) + Reservoir Sampling
│   ├── consumer/                        # Spark Structured Streaming Consumer (rf_v2 & hybrid_v3 + Heartbeat)
│   ├── fallback_worker/                 # Circuit Breaker heuristic thuần Python (DEGRADED_MODE)
│   ├── alert_worker/                    # Cổng Airlock 11 trường & AlertNotifier (Discord Webhook)
│   └── dashboard/                       # Streamlit + Plotly Dashboard & seed_mock_mongo.py
├── 01_Train_Offline_Spark.ipynb         # [Giai đoạn 1] Tiền xử lý & huấn luyện PySpark MLlib trên Colab
├── 02_Spark_Streaming_Consumer.ipynb    # [Giai đoạn 1] Spark Structured Streaming (Aiven Kafka + MongoDB Atlas)
├── 03_Kafka_Transaction_Producer.ipynb  # [Giai đoạn 1] Kafka Producer Demo & Load Test
├── 04_Streamlit_Dashboard.ipynb         # [Giai đoạn 1] Streamlit Dashboard + Cloudflare Quick Tunnel
└── README.md                            # Tài liệu tổng quan, kiến trúc, kết quả & kế hoạch nghiệm thu đồ án
```

### Chạy 4 Notebook Giai đoạn đầu (Google Colab + Cloud)
1. Tải thư mục `IE212` lên Google Drive gồm `dataset/creditcard.csv` và chứng chỉ Aiven Kafka (`aiven/ca.pem`, `service.cert`, `service.key`).
2. Cấu hình Colab Secrets gồm `MONGO_URI` (MongoDB Atlas) và `KEYSTORE_PASS`.
3. Chạy lần lượt theo thứ tự:
   1. [`01_Train_Offline_Spark.ipynb`](01_Train_Offline_Spark.ipynb) — Huấn luyện mô hình và xuất `models/fraud_rf_v2`, `models/threshold.json`, `dataset/test_stream.csv`.
   2. [`02_Spark_Streaming_Consumer.ipynb`](02_Spark_Streaming_Consumer.ipynb) — Khởi chạy luồng Spark Structured Streaming đọc từ Aiven Kafka và ghi Dual Sink.
   3. [`03_Kafka_Transaction_Producer.ipynb`](03_Kafka_Transaction_Producer.ipynb) — Phát luồng giao dịch Demo (100 GD) và chạy Load Test.
   4. [`04_Streamlit_Dashboard.ipynb`](04_Streamlit_Dashboard.ipynb) — Khởi chạy Streamlit Dashboard và lấy đường dẫn công khai qua Cloudflare Quick Tunnel.

### Chạy hệ thống đầy đủ bằng Docker Compose (Giai đoạn 2)

#### Bước 1: Chuẩn bị môi trường & dữ liệu
- Cài đặt **Docker Desktop** (khuyến nghị cấp tối thiểu 6–8 GB RAM cho WSL2).
- Tải `test_stream.csv` từ [Google Drive đồ án](https://drive.google.com/drive/folders/1N5jGQZYkxwQY4Zq6nex98u6BmKyWruRT?usp=drive_link) đặt vào thư mục `dataset/`.
- Tạo file `.env` từ `.env.example` và điền `DISCORD_WEBHOOK_URL`:
  ```powershell
  Copy-Item .env.example .env
  ```

#### Bước 2: Khởi động toàn bộ cụm dịch vụ
```powershell
docker compose up -d
docker compose ps
```
Mở trình duyệt truy cập Dashboard tại: **`http://127.0.0.1:8501`**.

#### Bước 3: Chạy các kịch bản Demo, Zero-day, Airlock & Chaos Engineering
```powershell
# (Tùy chọn) Seed dữ liệu mẫu để kiểm thử giao diện Dashboard nhanh
docker compose exec -T dashboard python seed_mock_mongo.py --clean
docker compose exec -T dashboard python seed_mock_mongo.py --clean --degraded

# 1. Phát luồng giao dịch thật qua Kafka (Demo hỗn hợp: 15 fraud + 75 legit + 10 zeroday)
docker compose --profile demo run --rm producer python app.py --mode demo --total 100 --delay 0.2

# 2. Phát luồng tấn công Zero-day (bắt bởi Isolation Forest trên hybrid_v3)
docker compose --profile demo run --rm producer python app.py --mode zeroday --total 20 --delay 0.4

# 3. Kiểm thử tải cao
docker compose --profile demo run --rm producer python app.py --mode loadtest --total 500 --delay 0.01

# 4. Xác nhận Airlock 2 chiều: mạng nội bộ bị chặn Internet, chỉ alert-worker ra ngoài được
docker compose exec -T consumer-hybrid-v3 python -c "import socket; socket.create_connection(('1.1.1.1', 443), timeout=3)"
docker compose exec -T fallback-rule-worker python -c "import socket; socket.create_connection(('1.1.1.1', 443), timeout=3)"
docker compose exec -T alert-worker python -c "import socket; s=socket.create_connection(('1.1.1.1', 443), timeout=3); s.close(); print('EXTERNAL_OK')"

# 5. Diễn tập Chaos Engineering: ngắt Spark Hybrid để kích hoạt DEGRADED_MODE, sau đó bật lại
docker stop ie212-consumer-hybrid-v3
docker start ie212-consumer-hybrid-v3
```

#### Bước 4: Huấn luyện / Đánh giá lại Hybrid ML & Chạy Unit Tests
```powershell
# Huấn luyện lại Isolation Forest và xuất biểu đồ đánh giá Hybrid (chạy local trên máy host có dataset/)
python -m ml.train_isolation_forest
python -m ml.evaluate_hybrid

# Chạy toàn bộ bộ Unit Tests trong các container
docker compose exec -T dashboard python test_dashboard.py
docker compose exec -T fallback-rule-worker python test_fallback_worker.py
docker compose exec -T alert-worker python test_alert_worker.py
docker compose exec -T alert-worker python test_notifier.py
docker compose exec -T consumer-rf-v2 python test_consumer.py
docker compose exec -T consumer-hybrid-v3 python test_consumer.py
docker compose exec -T consumer-hybrid-v3 python test_hybrid_scorer.py
docker compose --profile demo run --rm producer python test_producer.py
```

---

## 10. Nơi lưu trữ Tài liệu liên quan

- **Google Drive đồ án (Dataset gốc, báo cáo, slide thuyết trình, tài liệu tham khảo):**  
  https://drive.google.com/drive/folders/1N5jGQZYkxwQY4Zq6nex98u6BmKyWruRT?usp=drive_link
- **Mã nguồn GitHub:**  
  https://github.com/24520157-bao/real-time_credit_card_fraud_detection

---

## 11. Tài liệu tham khảo

### Bài báo khoa học tham khảo
1. **Real-Time Fraud Detection using Apache Kafka, Apache Spark, and PySpark MLlib** *(Dabas et al., IJSREM 2025)* — https://ijsrem.com/download/real-time-fraud-detection-using-apache-kafka-apache-spark-and-pyspark-mllib/fulltext.pdf
2. **Real-Time Credit Card Fraud Detection Using Spark Framework** *(Madhavi & Sivaramireddy, Springer 2021)* — https://www.researchgate.net/profile/Madhavi-A/publication/350098235_Real-Time_Credit_Card_Fraud_Detection_Using_Spark_Framework/links/606be28a299bf1252e2fe016/Real-Time-Credit-Card-Fraud-Detection-Using-Spark-Framework.pdf
3. **Credit Card Fraud Detection with PySpark MLlib: A Big Data Classification Study** *(Qumsiyeh et al., IEEE CSNT 2026)* — https://www.researchgate.net/publication/404671575_Credit_Card_Fraud_Detection_with_Pyspark_MLlib_A_Big_Data_Classification_Study
4. **AI-Powered Fraud Detection in Banking: A Big Data Analytics Perspective** *(Sharma et al., Journal of Intelligent Decision Making and Information Science, 2026)* — https://jidmis.org/index.php/jidmis/article/view/1616
5. **Isolation Forest** *(Liu, Ting & Zhou, IEEE ICDM 2008)* — https://doi.org/10.1109/ICDM.2008.17

### Dữ liệu & Tài liệu kỹ thuật
- **Dataset:** Kaggle – Credit Card Fraud Detection (ULB Machine Learning Group): https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
- **Tài liệu kỹ thuật:**
  1. Apache Kafka Documentation (Confluent Overview): https://docs.confluent.io/kafka/overview.html
  2. Apache Spark Documentation: https://spark.apache.org/docs/4.2.1/
  3. PySpark Documentation & API Reference: https://spark.apache.org/docs/latest/api/python/getting_started/index.html
  4. Spark MLlib Documentation: https://spark.apache.org/docs/latest/ml-guide.html
  5. Scikit-learn `IsolationForest` Documentation *(bổ sung)*: https://scikit-learn.org/stable/modules/generated/sklearn.ensemble.IsolationForest.html
  6. Docker Compose & Networking Documentation *(bổ sung)*: https://docs.docker.com/compose/
  7. MongoDB & PyMongo Documentation *(bổ sung)*: https://www.mongodb.com/docs/
  8. Streamlit Documentation *(bổ sung)*: https://docs.streamlit.io/
  9. Discord Developer Documentation – Webhooks *(bổ sung)*: https://discord.com/developers/docs/resources/webhook
