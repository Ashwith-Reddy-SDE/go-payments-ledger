TEST_DATABASE_URL ?= postgres://postgres:postgres@localhost:5432/ledger?sslmode=disable

.PHONY: test lint up down demo reconcile

test:
	TEST_DATABASE_URL=$(TEST_DATABASE_URL) go test -race -count=1 ./...

lint:
	test -z "$$(gofmt -l .)" && go vet ./...

up:
	docker compose up --build -d

down:
	docker compose down -v

demo:
	./scripts/demo.sh

reconcile:
	docker compose run --rm reconcile
