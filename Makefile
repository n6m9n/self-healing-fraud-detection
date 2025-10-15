.PHONY: up down build logs psql redis-cli scale-workers stats retrain loadtest test

retrain:
	docker compose run --rm trainer

loadtest:
	./scripts/loadtest.sh

test:
	cd services && ruff check . && pytest -q

up:
	docker compose up -d --build

down:
	docker compose down

build:
	docker compose build

logs:
	docker compose logs -f --tail=50

psql:
	docker compose exec postgres psql -U fraud -d fraud

redis-cli:
	docker compose exec redis redis-cli

scale-workers:
	docker compose up -d --scale worker=$(N)

# Quick pipeline health check: stream depth vs rows landed in Postgres
stats:
	@docker compose exec redis redis-cli XLEN transactions
	@docker compose exec redis redis-cli XPENDING transactions scorers
	@docker compose exec postgres psql -U fraud -d fraud -tc \
		"SELECT count(*) || ' rows, ' || count(*) FILTER (WHERE is_fraud_truth) || ' fraud' FROM transactions"
