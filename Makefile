# Quorum build targets. Run `make help` to list them.

GO      ?= go
BIN_DIR := bin
PKGS    := ./...

.PHONY: all build test race bench sim vet fmt clean help

all: vet test

## build: compile every package and put the binaries in ./bin
build:
	$(GO) build $(PKGS)
	$(GO) build -o $(BIN_DIR)/ ./cmd/...

## test: run all unit tests
test:
	$(GO) test $(PKGS)

## race: run all tests with the race detector
race:
	$(GO) test -race $(PKGS)

## bench: run benchmarks only (no unit tests), with allocation stats
bench:
	$(GO) test -run='^$$' -bench=. -benchmem $(PKGS)

## sim: print the story of one simulated run (SEED=42, WRITES=10 by default)
SEED ?= 42
WRITES ?= 10
sim:
	$(GO) run ./cmd/quorum-sim -seed $(SEED) -writes $(WRITES)

## vet: run go vet
vet:
	$(GO) vet $(PKGS)

## fmt: format all Go code
fmt:
	gofmt -s -w .

## clean: remove built binaries and test caches
clean:
	rm -rf $(BIN_DIR)
	$(GO) clean -testcache

## help: list targets
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/^## //'
