.PHONY: run run-worker test test-race lint frontend-dev frontend-build build

build:
	go build ./...

run:
	go run ./cmd/server/...

run-worker:
	go run ./cmd/worker/... -worker-id=$(WORKER_ID) -capacity=$(CAPACITY)

test:
	go test ./... -v

test-race:
	go test ./... -race -count=3

lint:
	golangci-lint run ./...

frontend-dev:
	cd frontend && bun run dev

frontend-build:
	cd frontend && bun run build
