FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY services/consumer/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Tải sẵn Kafka connector + transitive JARs lúc build rồi chép thẳng vào classpath của PySpark để chạy offline trong Airlock
RUN python -c "import glob, os, shutil, pyspark; \
    from pyspark.sql import SparkSession; \
    s = SparkSession.builder.master('local[1]') \
        .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5') \
        .config('spark.jars.ivy', '/tmp/ivy2') \
        .getOrCreate(); \
    s.stop(); \
    jars = glob.glob('/tmp/ivy2/jars/*.jar'); \
    assert any('spark-sql-kafka' in j for j in jars), f'Kafka JAR not found: {jars}'; \
    dst = os.path.join(os.path.dirname(pyspark.__file__), 'jars'); \
    [shutil.copy2(j, dst) for j in jars]; \
    shutil.rmtree('/tmp/ivy2')"

COPY services/consumer/app.py services/consumer/test_consumer.py ./

CMD ["python", "app.py"]
