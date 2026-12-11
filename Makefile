CONFIG ?= baseline
CONCURRENCY ?= 4
RUN ?= $(shell date +%Y%m%d-%H%M%S)
OUT ?= reports/runs/$(RUN)/$(CONFIG)
export CONFIG
export UV_CACHE_DIR ?= $(CURDIR)/.uv-cache

.PHONY: up health seed test eval load down clean db check
.env:
	python3 tools/env.py

db: .env
	docker compose up -d --wait postgres
	uv sync --frozen
	uv run --frozen python -m nimbus.admin init

up: .env
	docker compose up -d --wait postgres
	docker compose build chat
	docker compose run --rm --no-deps chat python -m nimbus.admin init
	docker compose up -d --no-build --wait

health:
	@curl -fsS http://127.0.0.1:8800/health | python3 -c 'import json,sys; r=json.load(sys.stdin); print(json.dumps(r,indent=2)); sys.exit(not r["ready"])'

seed:
	docker compose exec -T chat python -m nimbus.admin seed

check:
	uv run --frozen ruff check .
	uv run --frozen ruff format --check nimbus tests tools/env.py
	uv run --frozen pyright

test: db check
	uv run --frozen python tools/validate_data.py
	uv run --frozen python -m pytest -q

eval: db
	uv run --frozen python -m nimbus.eval --config $(CONFIG) --split eval --out $(OUT)
	uv run --frozen python -m nimbus.eval --config $(CONFIG) --split own --out $(OUT)

load:
	uv run --frozen python -m nimbus.load --config $(CONFIG) --concurrency $(CONCURRENCY) --out $(OUT)

down:
	docker compose down

clean:
	docker compose down --volumes

.PHONY: rollout
rollout:
	uv run --frozen python -m nimbus.rollout

.PHONY: release-check
release-check: test
	uv run --frozen python -m nimbus.release
