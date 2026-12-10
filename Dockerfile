FROM ghcr.io/astral-sh/uv:0.12.13 AS uv
FROM python:3.13.9-slim-bookworm
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY uv.lock pyproject.toml ./
RUN uv sync --frozen --no-dev
COPY . .
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
