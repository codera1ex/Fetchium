.PHONY: lint typecheck test check db-up db-migrate run-bot

lint:
	ruff check .
	ruff format --check .

typecheck:
	mypy bot core workers database tests

test:
	pytest -v

check: lint typecheck test

db-up:
	docker compose -f deploy/docker/docker-compose.yml up -d postgres redis

db-migrate:
	alembic upgrade head

run-bot:
	python -m bot.main
