.PHONY: build test test-integration lint fmt compose-up compose-down compose-config run-api run-worker migrate migrate-all

COMPOSE ?= docker compose
TENANT ?= demo
ENV_LOAD = if [ -f .env ]; then set -a; . ./.env; set +a; fi

build:
	go build ./...

test:
	go test -race ./...

test-integration:
	go test -race -tags=integration ./...

lint:
	golangci-lint run

fmt:
	gofmt -l -w cmd internal

compose-config:
	$(COMPOSE) config

compose-up:
	$(COMPOSE) up -d --wait

compose-down:
	$(COMPOSE) down

run-api:
	@$(ENV_LOAD); go run ./cmd/api

run-worker:
	@$(ENV_LOAD); go run ./cmd/worker

migrate:
	@$(ENV_LOAD); go run ./cmd/provision -tenant $(TENANT)

migrate-all:
	@$(ENV_LOAD); go run ./cmd/provision -all
