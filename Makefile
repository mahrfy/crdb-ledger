COMPOSE := docker compose
export node delay

.PHONY: up down cluster-up cluster-down status logs init-check demo clean restart-node kill-node api schema test test-unit loadtest chaos-demo

up:
	$(COMPOSE) up -d crdb1 crdb2 crdb3 haproxy
	@echo "waiting for init to finish..."
	$(COMPOSE) run --rm init
	@bash scripts/wait-ready.sh
	@bash scripts/node-status.sh

down:
	$(COMPOSE) down

cluster-up: up
cluster-down: down

status:
	bash scripts/node-status.sh

logs:
	$(COMPOSE) logs -f

init-check:
	$(COMPOSE) run --rm init

demo:
	bash scripts/failover-demo.sh "$$node"

kill-node: action := stop
restart-node: action := restart
kill-node restart-node:
	@case "$$node" in crdb1|crdb2|crdb3) ;; \
		*) echo "usage: make $@ node=crdb2 (crdb1, crdb2, or crdb3)" >&2; exit 1 ;; esac
	$(COMPOSE) $(action) "$$node"

clean:
	$(COMPOSE) down -v

# App and test helpers
api:
	uvicorn api.main:app --host 0.0.0.0 --port 8000

test: test-unit

# Unit and API tests; no Docker or database needed
test-unit:
	python -m pytest -q 'DB Schema/test_transaction_core.py' tests/test_api_http.py

loadtest:
	python loadtest/loadtest.py --workers 32 --duration 60

chaos-demo:
	bash scripts/chaos-loadtest.sh "$${node:-crdb2}" "$${delay:-10}"

# Apply schema + indexes + demo rows to the running cluster
schema:
	docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/schema.sql'
	docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/indexes.sql'
	docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/seed.sql'
