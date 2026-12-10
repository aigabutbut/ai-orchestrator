# syntax=docker/dockerfile:1.7
# Pola Dockerfile ai-queue-worker: venv terisolasi di builder, runtime slim + user non-root.
FROM python:3.12-slim AS builder
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --upgrade pip setuptools wheel \
 && pip install . \
 && find /opt/venv -name '__pycache__' -prune -exec rm -rf {} + \
 && pip uninstall -y pip setuptools wheel

FROM python:3.12-slim AS runtime
ARG APP_UID=10001
ARG APP_GID=10001
ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
RUN groupadd --system --gid ${APP_GID} app \
 && useradd --system --uid ${APP_UID} --gid app --no-create-home --shell /usr/sbin/nologin app
COPY --from=builder /opt/venv /opt/venv
USER app
WORKDIR /app
EXPOSE 8093 9121
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8093/healthz', timeout=3)"]
# Exec form: Python menerima SIGTERM (tini via `init: true` di compose).
ENTRYPOINT ["python", "-m", "ai_orchestrator"]
