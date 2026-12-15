FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY services/alert_worker/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY services/alert_worker/app.py services/alert_worker/test_alert_worker.py ./

CMD ["python", "app.py"]
