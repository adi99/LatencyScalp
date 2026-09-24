FROM python:3.13-slim@sha256:8d9d0b8bcf6506481eae4907c18f5e3e7902e629f5f6d684f9e7c32e85e3ddf0

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.lock ./requirements.lock
RUN python -m pip install --no-cache-dir --require-hashes -r requirements.lock \
    && groupadd --system latencyscalp \
    && useradd --system --gid latencyscalp --home-dir /app latencyscalp

COPY --chown=latencyscalp:latencyscalp . .
RUN mkdir -p /app/logs /app/data \
    && chown -R latencyscalp:latencyscalp /app/logs /app/data

USER latencyscalp

HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9090/healthz', timeout=3)"]

CMD ["python", "main.py"]
