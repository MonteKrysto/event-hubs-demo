SHELL := /bin/sh
.DEFAULT_GOAL := help
.NOTPARALLEL:
COMPOSE ?= docker compose
SERVICES ?=
NPM = $(COMPOSE) run --rm --no-deps --entrypoint npm tools
NODE = $(COMPOSE) run --rm --no-deps tools
.PHONY: help check env setup config pull build check-code check-license up web demo ready shell test-db test-db-shell test-unit test test-outbox test-ordering test-acceptance test-messaging test-all producer-db producer-db-shell consumer-db consumer-db-shell status logs stop down restart reset clean

help: ## Show the current messaging demo commands
	@awk 'BEGIN { FS = ":.*## "; print "Fiber messaging demo\n\nUsage: make <target> [SERVICES=\"...\"]\n" } /^[a-zA-Z0-9_-]+:.*## / { printf "  %-19s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

check: ## Check Docker, Compose, and the Docker engine
	@command -v docker >/dev/null 2>&1 || { echo 'Install and start Docker Desktop.' >&2; exit 1; }
	@$(COMPOSE) version >/dev/null
	@docker info >/dev/null 2>&1 || { echo 'Start Docker Desktop and try again.' >&2; exit 1; }

env: ## Create local settings without overwriting existing values
	@if [ ! -e .env ]; then cp .env.example .env; echo 'Created .env. Review the emulator license and set ACCEPT_EULA=Y.'; fi

setup: env build ## Prepare local settings and build the application
	@printf '\nReview the emulator license in .env.example, set ACCEPT_EULA=Y, then run make web.\n'

config: env check ## Validate configuration without printing credentials
	@$(COMPOSE) config --quiet

pull: check ## Download the broker, storage, and database images
	@$(COMPOSE) pull eventhubs azurite producer-db consumer-db test-db

build: check ## Check and compile TypeScript, build React, and package the application
	@$(COMPOSE) build web

check-code: build ## Validate source types, architecture rules, and builds

check-license: env check
	@$(COMPOSE) config --format json | awk '/"ACCEPT_EULA"[[:space:]]*:[[:space:]]*"Y"/ { accepted = 1 } END { if (!accepted) { print "Review the Microsoft emulator license linked in .env.example and set ACCEPT_EULA=Y." > "/dev/stderr"; exit 1 } }'

web: check-license build ## Start the direct-Kafka demo at http://localhost:58080
	@$(COMPOSE) stop web consumer
	@$(COMPOSE) up -d --remove-orphans web consumer
	@$(COMPOSE) port web 8088 | awk '{ print "\nOpen http://" $$0 "\n" }'

up: web ## Start the complete messaging demo

demo: web ## Start the complete messaging demo

ready: check-license build ## Verify authenticated Kafka topic readiness
	@$(COMPOSE) up -d eventhubs
	@$(NODE) dist/server/apps/ready.js

producer-db: env check ## Start the application database (port 55434)
	@$(COMPOSE) up -d --wait producer-db

producer-db-shell: producer-db ## Inspect application records and its outbox
	@$(COMPOSE) exec producer-db psql -U producer -d producer_app

consumer-db: env check ## Start the consumer inbox database (port 55433)
	@$(COMPOSE) up -d --wait consumer-db

consumer-db-shell: consumer-db ## Inspect saved group inboxes and processing progress
	@$(COMPOSE) exec consumer-db psql -U intake -d event_intake

test-db: check ## Start an isolated temporary test database (port 55435)
	@$(COMPOSE) up -d --wait test-db

test-db-shell: test-db ## Inspect the isolated test database
	@$(COMPOSE) exec test-db psql -U tester -d demo_tests

shell: build ## Open a shell in the application image
	@$(COMPOSE) run --rm --no-deps --entrypoint /bin/sh tools

test-unit: build ## Run unit tests without starting databases or Kafka
	@$(NPM) run test:unit:compiled

test: build test-db ## Run unit and isolated PostgreSQL/HTTP integration tests
	@$(NPM) run test:compiled

test-outbox: build test-db ## Test durable direct publication, retries, and independent monitoring
	@$(NODE) --test tests/integration/direct-*.test.js

test-ordering: build test-db ## Test source versions, inbox gaps, duplicate handling, and offset safety
	@$(NODE) --test tests/integration/ordering-*.test.js

test-acceptance: test-messaging ## Run the real Kafka acceptance exercise

test-messaging: check-license build test-db ## Test real Kafka delivery, outages, restarts, groups, and ordering
	@$(COMPOSE) up -d eventhubs
	@$(NODE) tests/acceptance/playground-acceptance.js

test-all: test test-messaging ## Run all tests and the real Kafka exercise

status: check ## Show application and tool containers
	@$(COMPOSE) --profile tools ps -a

logs: check ## Follow recent logs; optionally set SERVICES="web consumer"
	@$(COMPOSE) logs --follow --tail 100 $(if $(strip $(SERVICES)),$(SERVICES),web producer-db consumer consumer-db eventhubs)

stop: check ## Stop services and preserve application database volumes
	@$(COMPOSE) --profile tools stop $(SERVICES)

down: check ## Remove containers and network; preserve application database volumes
	@$(COMPOSE) --profile tools down

restart: check ## Restart services; optionally set SERVICES=consumer
	@$(COMPOSE) --profile tools restart $(SERVICES)

clean: ## Remove generated build output
	@rm -rf dist

reset: check ## DELETE application database volumes and remove all demo containers
	@$(COMPOSE) --profile tools down --volumes
