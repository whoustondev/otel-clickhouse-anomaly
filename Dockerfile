FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer/ ./producer/
COPY detector/ ./detector/
COPY api/ ./api/

# Default command runs the API; docker-compose overrides for producer & detector.
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8080"]
