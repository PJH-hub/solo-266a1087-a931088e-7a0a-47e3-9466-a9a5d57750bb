FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .

EXPOSE 8000
# Single process (shared in-memory queue pointer) with enough threads for the
# concurrent load generator; the lease sweeper runs as a background thread.
CMD ["gunicorn", "--workers", "1", "--threads", "16", "--bind", "0.0.0.0:8000", "--timeout", "120", "app:app"]
