COMPOSE = docker compose --env-file .env -f infra/compose.yaml

.PHONY: check test core pipeline budget logs stop
check:
	uv run --frozen --extra dev ruff check src tests
test:
	uv run --frozen --extra dev --extra forecast pytest -q
core:
	$(COMPOSE) up -d --build postgres kafka init api dispatch
pipeline:
	$(COMPOSE) --profile pipeline --profile forecast up -d --build
budget:
	$(COMPOSE) -f infra/compose.budget.yaml --profile pipeline --profile forecast up -d --build --scale archive=0
logs:
	$(COMPOSE) logs --tail=100 -f
stop:
	$(COMPOSE) --profile pipeline --profile forecast --profile source --profile backfill --profile demo down
