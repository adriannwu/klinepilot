FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=America/New_York \
    KLINEPILOT_DATA_DIR=/app/data \
    KLINEPILOT_HOST=0.0.0.0

RUN apt-get update && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py *.html watchlist.json ./
COPY reports/ ./reports/
COPY research/ ./research/

RUN mkdir -p /app/data
EXPOSE 8899
HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.getenv('US_STOCK_PORT', '8899') + '/healthz', timeout=3).close()"]
CMD ["python", "container_scheduler.py"]
