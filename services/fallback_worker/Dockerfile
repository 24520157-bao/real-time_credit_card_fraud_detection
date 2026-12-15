FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY services/fallback_worker/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY services/fallback_worker/*.py ./

CMD ["python", "app.py"]
