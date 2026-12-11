FROM ghcr.io/astral-sh/uv:0.12.13 AS uv
FROM python:3.13.9-slim-bookworm
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY uv.lock pyproject.toml ./
RUN uv sync --frozen --no-dev
COPY nimbus nimbus
COPY config config
COPY prompts prompts
COPY data/service_state.json data/knowledge.jsonl data/
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
