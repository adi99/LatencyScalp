FROM node:22-bookworm-slim@sha256:c3de60bf2f9dd0ac6370e6117950ff62d6e339527e7472301c9c78a017978392 AS dashboard-build
WORKDIR /build
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard/ ./
RUN npm run build

FROM python:3.13-slim@sha256:8d9d0b8bcf6506481eae4907c18f5e3e7902e629f5f6d684f9e7c32e85e3ddf0

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.lock ./requirements.lock
RUN python -m pip install --no-cache-dir --require-hashes -r requirements.lock \
    && groupadd --gid 10001 latencyscalp \
    && useradd --uid 10001 --gid latencyscalp --home-dir /app latencyscalp

COPY --chown=latencyscalp:latencyscalp . .
COPY --from=dashboard-build --chown=latencyscalp:latencyscalp /build/dist ./dashboard/dist
ARG RELEASE_VERSION=development
ENV RELEASE_VERSION=$RELEASE_VERSION
LABEL org.opencontainers.image.version=$RELEASE_VERSION
# /app/hosted is shared with the HTTPS proxy in one-click hosted installs (deploy/docker-compose.yml).
RUN mkdir -p /app/logs /app/data /app/hosted \
    && chown -R latencyscalp:latencyscalp /app/logs /app/data /app/hosted

USER latencyscalp

HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9090/healthz', timeout=3)"]

CMD ["python", "main.py"]
