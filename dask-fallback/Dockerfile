# Build context: repository root (see docker-compose.yml, profile "fallback")
FROM python:3.10-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends gcc g++ && rm -rf /var/lib/apt/lists/*
COPY dask-fallback/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY dask-fallback/config.yaml dask-fallback/monitor.py dask-fallback/dask_processor.py dask-fallback/orchestrator.py ./
COPY data/schema_registry.py ./
COPY ml_model/stress_ml/__init__.py ml_model/stress_ml/features.py ./stress_ml/
COPY schemas /schemas
CMD ["python", "orchestrator.py"]
