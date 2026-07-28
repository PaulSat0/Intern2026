# ─────────────────────────────────────────────
#  Backend Dockerfile
#  Python 3.12-slim | FastAPI + asyncpg + scikit-learn
# ─────────────────────────────────────────────
FROM python:3.12-slim

# Keeps Python from buffering stdout/stderr so logs appear immediately
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Install system deps needed by some Python packages (e.g. numpy C extensions)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies first (layer-cached unless requirements change)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY main.py .

EXPOSE 8000

CMD ["python", "main.py"]
