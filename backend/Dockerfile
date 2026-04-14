# --- backend/Dockerfile ---

# --- Stage 1: Base & Dependencies ---
FROM python:3.12-slim AS base

ENV LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    PYTHONUTF8=1 \
    PYTHONUNBUFFERED=1 \
    UV_PROJECT_ENVIRONMENT=/app/.venv \
    PATH="/root/.local/bin/:$PATH"

WORKDIR /app

# 1. Install curl/certificates FIRST so the uv installer works
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# 2. Install uv standalone
ADD https://astral.sh/uv/install.sh /uv-installer.sh
RUN sh /uv-installer.sh && rm /uv-installer.sh


# 3. Copy only dependency files to leverage caching
COPY pyproject.toml uv.lock ./


# 4. Sync dependencies (nuitka included if in pyproject.toml, otherwise uv add nuitka)
RUN uv sync --frozen --no-dev --no-install-project


# --- Stage 2: Testing / Development (FAST) ---
COPY config/ ./config/
COPY services/ ./services/
COPY utils/ ./utils/
COPY topology.yaml .
COPY backend/ ./backend/
CMD ["uv", "run", "uvicorn", "backend.app:app", "--host", "0.0.0.0", "--port", "8000"]