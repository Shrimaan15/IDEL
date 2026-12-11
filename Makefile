.PHONY: db-up db-down migrate-up migrate-down test test-race test-integration vet run replay load chaos stress

POSTGRES_PORT ?= 5432
DATABASE_URL ?= postgres://ledger:ledger@localhost:$(POSTGRES_PORT)/ledger?sslmode=disable
REPLAY_FILE ?= requests.jsonl
LOAD_ARGS ?=
CHAOS_ARGS ?=

db-up:
	POSTGRES_PORT="$(POSTGRES_PORT)" docker-compose up -d --wait postgres

db-down:
	docker-compose down

migrate-up:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/migrate up

migrate-down:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/migrate down

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

test-integration:
	POSTGRES_PORT="$(POSTGRES_PORT)" docker-compose up -d --wait postgres
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/migrate up
	DATABASE_URL="$(DATABASE_URL)" go test -tags=integration ./tests/integration/...

run:
	go run ./cmd/ledgerd

replay:
	go run ./cmd/replayctl replay --file "$(REPLAY_FILE)"

load:
	go run ./cmd/replayctl load $(LOAD_ARGS)

chaos:
	go run ./cmd/replayctl chaos $(CHAOS_ARGS)

stress:
	bash ./scripts/load-chaos.sh load
