FROM python:3.11-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    ca-certificates curl git \
    chromium chromium-driver fonts-liberation \
    libxml2-dev libxslt-dev python3-dev gcc \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV TELEGRAM_BOT_TOKEN="" \
    YANDEX_GEOCODER_API_KEY=""

HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
  CMD python -m core.healthcheck || exit 1

CMD ["python", "run_bot.py"]


