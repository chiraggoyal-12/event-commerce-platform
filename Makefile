.PHONY: help build up down clean logs ps smoke dlq load-test seed-data

help:            ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

SERVICES := order-service inventory-service payment-service notification-service

build:           ## Build all service images (one at a time: four parallel Maven builds are memory-hungry)
	@for s in $(SERVICES); do docker compose build $$s || exit 1; done

up: build        ## Build images, start the whole platform and wait until healthy
	docker compose up -d --wait

down:            ## Stop everything (keeps data volumes)
	docker compose down

clean:           ## Stop everything and delete data volumes
	docker compose down -v

logs:            ## Tail service logs
	docker compose logs -f order-service inventory-service payment-service notification-service

ps:              ## Show container status
	docker compose ps

smoke:           ## Run the end-to-end saga smoke test against the running stack
	bash scripts/smoke-test.sh

dlq:             ## List every service's dead-letter topics with message counts
	@for port in 8081 8082 8083 8084; do echo "--- localhost:$$port/admin/dlq"; curl -s localhost:$$port/admin/dlq; echo; done

seed-data:       ## Reset the demo catalog to its initial stock levels (seeded automatically on first start)
	bash scripts/seed-data.sh

load-test:       ## Generate order traffic (RATE=40 DURATION=3m by default) and print P95/P99
	bash scripts/load-test.sh
