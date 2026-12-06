SHELL := /bin/bash

# Tools run at pinned versions so local and CI results match. Keep them at
# the versions saas-go pins.
GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
GOVULNCHECK   := go run golang.org/x/vuln/cmd/govulncheck@v1.9.0

.PHONY: help build test test-unit lint fmt vet vuln tidy

help: ## list targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## compile the package
	go build ./...

test: ## run all tests; database tests run when TEST_DATABASE_URL is set
	go test -race -count=1 ./...

test-unit: ## run tests that need no database
	TEST_DATABASE_URL= go test -race -count=1 ./...

lint: ## run golangci-lint (same pinned version as CI)
	$(GOLANGCI_LINT) run ./...

fmt: ## format code (gofmt + goimports via golangci-lint)
	$(GOLANGCI_LINT) fmt ./...

vet: ## run go vet
	go vet ./...

vuln: ## report known vulnerabilities the code reaches (same pinned govulncheck as CI)
	$(GOVULNCHECK) ./...

tidy: ## tidy go.mod and go.sum
	go mod tidy
