BINARY      := extractor
PKG         := ./cmd/extractor
BIN_DIR     := bin
IMAGE       := asana-extractor
TAG         ?= latest

.DEFAULT_GOAL := build

.PHONY: build
build: ## Build the binary into bin/
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/$(BINARY) $(PKG)

.PHONY: run
run: ## Run the extractor (reads .env / env vars)
	go run $(PKG)

.PHONY: test
test: ## Run the test suite
	go test ./...

.PHONY: vet
vet: ## Run go vet
	go vet ./...

.PHONY: fmt
fmt: ## Format the code
	go fmt ./...

.PHONY: tidy
tidy: ## Tidy go.mod / go.sum
	go mod tidy

.PHONY: check
check: fmt vet test ## Format, vet, and test

.PHONY: docker-build
docker-build: ## Build the Docker image
	docker build -t $(IMAGE):$(TAG) .

.PHONY: docker-run
docker-run: ## Run the image (pass config via --env-file .env)
	docker run --rm --env-file .env -v $(PWD)/output:/output $(IMAGE):$(TAG)

.PHONY: docker-build-orchestrator
docker-build-orchestrator: ## Build the orchestrator Docker image
	docker build -f Dockerfile.orchestrator -t asana-orchestrator:$(TAG) .

.PHONY: docker-build-worker
docker-build-worker: ## Build the worker Docker image
	docker build -f Dockerfile.worker -t asana-worker:$(TAG) .

.PHONY: compose-up
compose-up: ## Start the full compose stack (builds images)
	docker compose up --build

.PHONY: compose-down
compose-down: ## Tear down the compose stack
	docker compose down

.PHONY: clean
clean: ## Remove build artifacts
	rm -rf $(BIN_DIR)

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'
