.PHONY: up down migrate test psql tidy worker race

up:
	docker compose up -d postgres redis

down:
	docker compose down

tidy:
	docker compose run --rm dev go mod tidy

migrate:
	docker compose run --rm dev go run ./cmd/parity-api migrate

test:
	docker compose run --rm dev go test ./... -count=1

psql:
	docker compose exec postgres psql -U parity -d parity

worker:
	docker compose --profile workers up outbox-worker

race:
	docker compose run --rm dev go test ./... -race -count=1
