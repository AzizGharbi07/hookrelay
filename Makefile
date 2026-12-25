.PHONY: proto lint test build bench docker-up docker-down kind-up kind-down

proto:
	buf lint
	buf generate

lint:
	go vet ./...
	golangci-lint run ./...

test:
	go test -race -cover ./...

test-integration:
	go test -v -tags=integration ./tests/integration/...

bench:
	go test -bench=. -benchmem -benchtime=500ms -run='^$$' ./internal/...

build:
	go build -o bin/ingest-api ./cmd/ingest-api
	go build -o bin/delivery-worker ./cmd/delivery-worker
	go build -o bin/sink-sim ./cmd/sink-sim

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down -v

kind-up:
	./scripts/kind-up.sh

kind-down:
	kind delete cluster --name hookrelay
