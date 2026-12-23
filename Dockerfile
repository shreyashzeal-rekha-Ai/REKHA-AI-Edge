FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        ffmpeg \
        ca-certificates \
        v4l-utils \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Build arg to opt into OpenCV motion_gate support on amd64/arm64 images
ARG INSTALL_MOTION=false
COPY requirements-motion.txt .
RUN if [ "$INSTALL_MOTION" = "true" ]; then pip install --no-cache-dir -r requirements-motion.txt; fi

COPY edge/ ./edge/

# Create unprivileged runtime user and default state/config dirs
RUN useradd --system --create-home --uid 10001 rekha \
    && mkdir -p /var/lib/rekha-edge /etc/rekha-edge \
    && chown -R rekha:rekha /var/lib/rekha-edge /etc/rekha-edge /app

USER rekha

ENV STATE_FILE=/var/lib/rekha-edge/state.json \
    LOCAL_CAMERAS_FILE=/etc/rekha-edge/local_cameras.yaml

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import os, urllib.request; port=os.getenv('HEALTH_PORT','9108'); urllib.request.urlopen(f'http://127.0.0.1:{port}/healthz', timeout=3)" || exit 1

ENTRYPOINT ["python", "-m", "edge.main"]
