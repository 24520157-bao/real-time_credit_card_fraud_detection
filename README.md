# Hệ thống Phát hiện Gian lận Thẻ Tín dụng Thời gian thực (IE212)

Đồ án môn học **IE212 – Công nghệ Dữ liệu lớn (Big Data)** xây dựng hệ thống phát hiện gian lận giao dịch thẻ tín dụng theo thời gian thực (Real-time Credit Card Fraud Detection), kết hợp giữa huấn luyện mô hình học máy phân tán trên **Apache Spark** và xử lý luồng dữ liệu trực tuyến với **Apache Kafka**, **Spark Structured Streaming**, **MongoDB** và **Streamlit**.

---

## 1. Bối cảnh

Cùng với sự bùng nổ của thương mại điện tử và thanh toán không tiền mặt, số lượng giao dịch thẻ tín dụng tăng trưởng nhanh chóng kéo theo rủi ro gian lận ngày càng phức tạp. Việc phát hiện kịp thời các giao dịch bất thường có ý nghĩa sống còn trong việc giảm thiểu thiệt hại tài chính và bảo vệ uy tín của các tổ chức tín dụng.

Tuy nhiên, bài toán phát hiện gian lận thẻ tín dụng đặt ra hai thách thức lớn:
- **Dữ liệu mất cân bằng cực độ (Extreme Class Imbalance):** Tỷ lệ giao dịch gian lận chỉ chiếm khoảng **0.172%** trên tổng số giao dịch, khiến các mô hình phân loại thông thường dễ bỏ sót gian lận nếu chỉ tối ưu theo độ chính xác tổng thể (Accuracy).
- **Yêu cầu xử lý thời gian thực (Real-time Processing):** Giao dịch cần được tiếp nhận, phân tích và cảnh báo gần như ngay lập tức với độ trễ thấp ngay khi phát sinh, thay vì chỉ kiểm tra hậu kiểm theo lô (batch).

---

## 2. Mục tiêu

1. **Huấn luyện và tối ưu mô hình học máy trên Big Data:**
   - Tiền xử lý dữ liệu và xây dựng pipeline huấn luyện bằng **PySpark MLlib** (`StandardScaler`, `VectorAssembler`, `Pipeline`).
   - Thử nghiệm và so sánh các mô hình phân loại: `LogisticRegression`, `RandomForestClassifier`, và `GBTClassifier` kết hợp xử lý mất cân bằng dữ liệu bằng trọng số (`weightCol`).
   - Tinh chỉnh siêu tham số bằng `CrossValidator` tối ưu theo chỉ số **PR-AUC** và tìm ngưỡng phân loại tối ưu theo **F1-Score**, sau đó lưu trữ `PipelineModel` để tái sử dụng cho suy luận trực tuyến.
2. **Xây dựng luồng xử lý dữ liệu thời gian thực (End-to-End Streaming Pipeline):**
   - Giả lập luồng giao dịch trực tuyến gửi vào **Apache Kafka** (topic `transactions_input`).
   - Sử dụng **Spark Structured Streaming** để đọc dữ liệu từ Kafka, tải `PipelineModel` đã huấn luyện để dự đoán gian lận theo thời gian thực, và lưu kết quả vào **MongoDB**.
3. **Trực quan hóa và giám sát hệ thống:**
   - Xây dựng **Dashboard thời gian thực** bằng **Streamlit** kết nối trực tiếp tới MongoDB để theo dõi lưu lượng giao dịch, tỷ lệ gian lận và cảnh báo các giao dịch bất thường.

---

## 3. Công cụ và Công nghệ sử dụng

| Nhóm công nghệ | Công cụ / Thư viện | Vai trò trong hệ thống |
| :--- | :--- | :--- |
| **Ngôn ngữ & Môi trường** | Python 3, Google Colab, Google Drive | Phát triển, thực thi notebook và lưu trữ mô hình, dữ liệu, tài nguyên |
| **Xử lý Dữ liệu lớn & ML** | Apache Spark (`PySpark`), Spark MLlib, Spark Structured Streaming (`spark-sql-kafka-0-10`) | Huấn luyện mô hình phân tán và suy luận (inference) trên luồng dữ liệu thời gian thực |
| **Message Broker** | Apache Kafka (Aiven Cloud với SSL/mTLS), `kafka-python` | Truyền tải và hàng đợi luồng sự kiện giao dịch thời gian thực |
| **Cơ sở dữ liệu** | MongoDB, `pymongo`, `certifi` | Lưu trữ kết quả dự đoán giao dịch và phục vụ truy vấn cho Dashboard |
| **Phân tích & Trực quan hóa** | `pandas`, `numpy`, `scikit-learn`, `matplotlib` | Xử lý dữ liệu phụ trợ, đánh giá mô hình (PR-AUC, ROC-AUC, F1-Score, 95% CI) và vẽ biểu đồ |
| **Dashboard & Triển khai** | Streamlit, Cloudflare Tunnel (`cloudflared`) | Xây dựng giao diện giám sát trực tuyến và public Dashboard từ Google Colab |

---

## 4. Cấu trúc tài nguyên đồ án

Thư mục đồ án trên Google Drive bao gồm các thành phần chính sau:

- `01_Train_Offline_Spark.ipynb`: Khám phá dữ liệu, xây dựng pipeline, so sánh mô hình (`LR`, `RF`, `GBT`), tinh chỉnh siêu tham số và lưu `PipelineModel` (`models/fraud_rf_v2`).
- `02_Spark_Streaming_Consumer.ipynb`: Spark Structured Streaming consumer đọc giao dịch từ Kafka, dự đoán gian lận bằng mô hình đã huấn luyện và ghi kết quả vào MongoDB.
- `03_Kafka_Transaction_Producer.ipynb`: Kafka producer giả lập luồng giao dịch thẻ tín dụng gửi lên topic `transactions_input`.
- `04_Streamlit_Dashboard.ipynb`: Khởi chạy giao diện giám sát thời gian thực bằng Streamlit và mở đường hầm truy cập qua `cloudflared`.
- `aiven/`: Chứng chỉ SSL/TLS và cấu hình kết nối đến Aiven Kafka.
- `dataset/`: Chứa tập dữ liệu giao dịch thẻ tín dụng.
- `models/`: Lưu trữ các mô hình `PipelineModel` đã huấn luyện.
- `images/`: Chứa các biểu đồ đánh giá và hình ảnh minh họa của đồ án.

---

## 5. Đường dẫn Tài nguyên

- **Dataset (Kaggle – Credit Card Fraud Detection, ULB Machine Learning Group):**  
  https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud  
  *(Gồm 284,807 giao dịch thẻ tín dụng, trong đó có 492 giao dịch gian lận (~0.172%), với 28 đặc trưng ẩn danh PCA `V1`–`V28` cùng `Time`, `Amount` và nhãn `Class`.)*

- **Thư mục Google Drive đồ án (IE212):**  
  https://drive.google.com/drive/folders/1N5jGQZYkxwQY4Zq6nex98u6BmKyWruRT?usp=drive_link
