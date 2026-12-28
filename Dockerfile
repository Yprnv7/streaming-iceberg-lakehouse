FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml .
COPY src/ ./src/
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
ENV PYTHONPATH=/app/src

COPY . .

RUN addgroup --system appuser && adduser --system --ingroup appuser appuser && \
    mkdir -p /app/data/lakehouse && chown -R appuser:appuser /app

USER appuser

EXPOSE 8000

CMD ["uvicorn", "dashboard.app:app", "--host", "0.0.0.0", "--port", "8000"]
