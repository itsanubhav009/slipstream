.PHONY: gen lint test test-integration up down run-processor run-api run-generator loadtest

gen:
	buf lint && buf generate

lint:
	golangci-lint run ./...

# Unit tests plus the Postgres crash-restart test (needs DATABASE_URL or a local Postgres).
test:
	go test -race -count=1 ./...

# Everything, including the real-Kafka tests: start the stack first with `make up`.
test-integration: up
	KAFKA_BROKERS=localhost:19092 DATABASE_URL=postgres://slipstream:slipstream@localhost:5432/slipstream \
	REDIS_ADDR=localhost:6379 OPENSEARCH_URL=http://localhost:9200 go test -race -count=1 -v ./internal/integration/

up:
	docker compose up -d redpanda postgres redis opensearch prometheus grafana
	./deploy/wait-for-stack.sh

down:
	docker compose down -v

run-processor:
	go run ./cmd/processor
run-api:
	go run ./cmd/api
run-generator:
	go run ./cmd/generator -vehicles 500

loadtest:
	go run ./cmd/loadtest -rate 50000 -seconds 60
