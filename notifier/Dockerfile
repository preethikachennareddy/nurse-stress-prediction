# Build context: repository root (see docker-compose.yml). Used for the notifier and the mock webhook.
FROM python:3.11-slim
WORKDIR /app
COPY notifier/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY notifier/notifier.py notifier/mock_webhook.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "notifier.py"]
