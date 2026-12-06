# -----------------------------------------------------------------------------
# Image for the two FastAPI services:
#   * analytics API  (miop.api.main:app)        - port 8000
#   * mock source API (miop.source_api.app:app) - port 8001 (fuel prices, weather)
# Dependencies are installed from uv.lock for reproducible builds.
# -----------------------------------------------------------------------------
FROM python:3.11-slim

COPY --from=ghcr.io/astral-sh/uv:0.9.17 /uv /bin/uv

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    MIOP_PROJECT_ROOT=/opt/platform \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /opt/platform

# 1) dependencies only (cached layer)
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --extra api --no-install-project

# 2) application code
COPY src ./src
RUN uv sync --frozen --no-dev --extra api

RUN useradd --create-home --uid 10001 app && chown -R app /opt/platform
USER app

EXPOSE 8000 8001
CMD ["uvicorn", "miop.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
