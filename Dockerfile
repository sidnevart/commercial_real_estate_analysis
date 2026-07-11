FROM python:3.11-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    ca-certificates curl git gnupg \
    fonts-liberation \
    libxml2-dev libxslt-dev python3-dev gcc \
    && curl -fsSL https://dl.google.com/linux/linux_signing_key.pub \
       | gpg --dearmor -o /usr/share/keyrings/google-chrome.gpg \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/google-chrome.gpg] https://dl.google.com/linux/chrome/deb/ stable main" \
       > /etc/apt/sources.list.d/google-chrome.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends google-chrome-stable \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

RUN google-chrome --version \
    && python -c "import aiohttp_socks"

COPY bot/ ./bot/
COPY core/ ./core/
COPY parser/ ./parser/
COPY scripts/ ./scripts/
COPY run_bot.py config.yaml historical_cian_snapshots.json ./
COPY cian_sale_all.csv cian_rent_all.csv ./

ENV TELEGRAM_BOT_TOKEN="" \
    YANDEX_GEOCODER_API_KEY=""

HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
  CMD python -m core.healthcheck || exit 1

CMD ["python", "run_bot.py"]
