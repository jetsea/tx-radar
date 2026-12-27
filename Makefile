# Makefile — Tx-Radar (run from the project root so .env resolves correctly)
#
# Override via environment variable, e.g.:
#   COMPOSE="docker compose -f deployments/docker/docker-compose.yml" make up
#   WAIT_RETRIES=60 WAIT_INTERVAL=1 make up
COMPOSE       ?= docker compose -f deployments/docker/docker-compose.yml
WAIT_RETRIES  ?= 30
WAIT_INTERVAL ?= 2

.PHONY: up down clean run build logs status init-env wait

## Start dependency services in the background and wait until healthy
## (postgres has a healthcheck; influxdb waits for the running state).
up:
	$(COMPOSE) up -d --wait
	@echo "All services are up and healthy."
	@$(COMPOSE) ps

## Poll until every service is healthy / running.
## Use this as a fallback if your Compose version does not support --wait.
wait:
	@retries=$(WAIT_RETRIES); ok=0; \
	while [ $$retries -gt 0 ]; do \
	  bad=$$($(COMPOSE) ps --format json | grep -E '"Health":"(starting|unhealthy)"' | wc -l | tr -d ' '); \
	  total=$$($(COMPOSE) ps --format json | grep -c . || true); \
	  if [ "$$bad" -eq 0 ] && [ "$$total" -gt 0 ]; then ok=1; break; fi; \
	  echo "Waiting for services to become healthy (attempts left: $$retries)..."; \
	  sleep $(WAIT_INTERVAL); \
	  retries=$$((retries - 1)); \
	done; \
	if [ "$$ok" -ne 1 ]; then \
	  echo "ERROR: services did not become healthy in time."; \
	  $(COMPOSE) ps; exit 1; \
	fi; \
	echo "All services are healthy/running."; \
	$(COMPOSE) ps

## Stop services but keep the data volumes
down:
	$(COMPOSE) down

## Stop services and REMOVE the data volumes (DELETES all stored data)
clean:
	$(COMPOSE) down -v

## Start dependencies (waits for healthy) then run the app from the project root.
run: up
	go run ./cmd

## Build the binary into bin/ (mkdir -p is explicit for safety)
build:
	@mkdir -p bin
	go build -o bin/tx-radar ./cmd

## Tail logs of all dependency services
logs:
	$(COMPOSE) logs -f

## Show service status
status:
	$(COMPOSE) ps

## Create .env from the template if it does not exist yet
init-env:
	@if [ ! -f .env ]; then \
	  cp .env.example .env; \
	  echo "Created .env from .env.example — please fill in your secrets."; \
	else \
	  echo ".env already exists, nothing to do."; \
	fi