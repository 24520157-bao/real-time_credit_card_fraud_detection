FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false

WORKDIR /app

COPY services/dashboard/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY services/dashboard/app.py services/dashboard/test_dashboard.py ./

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
