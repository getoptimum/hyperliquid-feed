BINDIR := bin
GOLANGCI_LINT ?= golangci-lint
GO_LICENSES_VERSION := v1.6.0
ALLOWED_LICENSES := Apache-2.0,MIT,BSD-2-Clause,BSD-3-Clause,ISC
FUZZTIME ?= 30s

.PHONY: help build test test-race lint licenses fuzz clean

help: ## Show help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-10s\033[0m %s\n", $$1, $$2}'

build: ## Build hlfeed into bin/
	go build -o $(BINDIR)/hlfeed ./cmd/hlfeed

test: ## Run the unit tests
	go test -count=1 ./...

test-race: ## Run the unit tests under the race detector
	go test -race -count=1 ./...

lint: ## Run golangci-lint v2 (set GOLANGCI_LINT to its path)
	$(GOLANGCI_LINT) run ./...

licenses: ## Fail on a dependency whose license is not allowed
	go run github.com/google/go-licenses@$(GO_LICENSES_VERSION) check ./... --allowed_licenses=$(ALLOWED_LICENSES)

fuzz: ## Run each fuzz target for FUZZTIME
	go test -run '^$$' -fuzz '^FuzzParseFrame$$' -fuzztime $(FUZZTIME) ./wire/
	go test -run '^$$' -fuzz '^FuzzSplitContainer$$' -fuzztime $(FUZZTIME) ./wire/

clean: ## Remove build output
	rm -rf $(BINDIR)
