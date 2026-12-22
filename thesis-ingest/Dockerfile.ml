FROM python:3.12-slim-bookworm AS dependencies
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless libgomp1 \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir numpy==2.2.6 pandas==2.2.3 scikit-learn==1.6.1 \
    joblib==1.5.1 xgboost==2.1.4 pyspark==3.5.7 'setuptools<81'
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 ML_CONTAINER=1
WORKDIR /tmp
ENTRYPOINT ["python", "/app/worker.py"]

FROM dependencies AS worker
COPY src/thesis_ingest/ml/worker.py /app/worker.py
USER 50000:50000

FROM dependencies AS gpu
RUN pip install --no-cache-dir torch==2.7.1 --index-url https://download.pytorch.org/whl/cu126
COPY src/thesis_ingest/ml/worker.py /app/worker.py
USER 50000:50000
