# 1. Lấy sẵn hệ điều hành Linux gọn nhẹ có cài Python 3.11
FROM python:3.11-slim-bookworm

# 2. In log Python ngay lập tức (không bị đệm trong container)
ENV PYTHONUNBUFFERED=1

# 3. Đặt thư mục làm việc bên trong container là /app
WORKDIR /app

# 4. Copy requirements trước rồi mới cài -> tận dụng cache của Docker (sửa app.py không phải cài lại pip)
COPY services/producer/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# 5. Copy code Python vào /app
COPY services/producer/app.py services/producer/test_producer.py ./

# 6. Lệnh mặc định khi container khởi chạy
CMD ["python", "app.py"]