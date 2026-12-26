FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

# System deps (ffmpeg for audio decoding + git for auto-updater)
RUN apt-get update && \
    apt-get install -y --no-install-recommends git ca-certificates ffmpeg libffi-dev && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Install Python dependencies first (better Docker caching)
COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copy source AFTER deps (important for rebuild speed)
COPY . .

CMD ["python", "updater.py"]
