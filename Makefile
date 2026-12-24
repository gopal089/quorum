# Quorum build targets. Run `make help` to list them.

GO      ?= go
BIN_DIR := bin
PKGS    := ./...

.PHONY: all build test race bench sim sim-check sim-seeds demo demo-serve proto vet fmt clean help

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

## sim-check: check one simulated run for Raft safety and linearizability (SEED=42; BUGS=stale-read plants a bug)
BUGS ?=
sim-check:
	$(GO) run ./cmd/quorum-sim -seed $(SEED) -check $(if $(BUGS),-bugs $(BUGS))

## sim-seeds: run the simulator suites on SEEDS seeds per profile from seed FIRST (10000 from 1 by default)
SEEDS ?= 10000
FIRST ?= 1
sim-seeds:
	QUORUM_SIM_SEEDS=$(SEEDS) QUORUM_SIM_FIRST_SEED=$(FIRST) $(GO) test -count=1 -timeout 3h -run '^(TestSafetyUnderChaos|TestLinearizable|TestShardController|TestShardedQuorum)$$' ./sim

## demo: build the browser demo into ./demo (static files, ready for any web host)
demo:
	GOOS=js GOARCH=wasm $(GO) build -trimpath -ldflags='-s -w' -o demo/quorum.wasm ./cmd/quorum-wasm
	install -m 0644 "$$($(GO) env GOROOT)/lib/wasm/wasm_exec.js" demo/wasm_exec.js

## demo-serve: build the demo and serve it on http://localhost:8090 (needs python3)
demo-serve: demo
	python3 -m http.server --bind 127.0.0.1 --directory demo 8090

## proto: regenerate the gRPC code in proto/raftpb from proto/raft.proto (needs protoc)
proto:
	$(GO) build -o $(BIN_DIR)/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go
	$(GO) build -o $(BIN_DIR)/protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc
	protoc --plugin=protoc-gen-go=$(BIN_DIR)/protoc-gen-go \
		--plugin=protoc-gen-go-grpc=$(BIN_DIR)/protoc-gen-go-grpc \
		--go_out=. --go_opt=module=github.com/gopal089/quorum \
		--go-grpc_out=. --go-grpc_opt=module=github.com/gopal089/quorum \
		proto/raft.proto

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
