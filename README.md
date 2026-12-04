# Quorum

A fault-tolerant distributed key-value store written in Go, built on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf) implemented from
scratch (no Raft libraries).

> Status: early development. A single-server key-value store with a
> crash-safe write-ahead log works, and Raft leader election, log
> replication and commit run in a deterministic simulator (`make sim`).
> Next: running Raft across real servers.

## Goals

- A correct Raft implementation that follows Figure 2 of the paper.
- A replicated key-value store with exactly-once client operations.
- A deterministic simulator that can replay any failure from a seed.
- Linearizability checking of real client histories with Porcupine.
- A browser demo that shows leader election and replication live.

## Layout

| Path | Purpose |
|------|---------|
| `raft/` | Pure Raft logic: no network, disk or clock inside |
| `storage/` | Write-ahead log and snapshots |
| `transport/` | gRPC between nodes |
| `kv/` | Key-value map and duplicate filter |
| `server/` | Wires one node together |
| `client/` | Go client library |
| `sim/` | Deterministic simulator (fake network, fake clock, seed) |
| `checker/` | Linearizability checks with Porcupine |
| `web/` | Browser demo |
| `proto/` | Protobuf definitions |
| `cmd/quorum-server/` | Server binary |
| `cmd/quorum-cli/` | Command-line client |
| `cmd/quorum-bench/` | Benchmark tool |
| `cmd/quorum-sim/` | Prints the election story of a simulated cluster |
| `deploy/` | Docker and cluster configs |
| `docs/` | Documentation, including `LEARN.md` |

## Getting started

Requires Go 1.22 or newer.

```bash
make build   # compile everything into ./bin
make test    # run tests
make race    # run tests with the race detector
make bench   # run benchmarks
```

## Running a single server

```bash
make build
./bin/quorum-server --data-dir data --addr :8080
```

```bash
curl -i -X PUT -d blue localhost:8080/kv/color   # 204: saved to disk
curl localhost:8080/kv/color                      # blue
curl -i -X DELETE localhost:8080/kv/color         # 204
```

Every write is appended to a write-ahead log and fsynced before the server
replies, so acknowledged writes survive `kill -9` and power loss. On start,
the log is replayed to rebuild the data.

## Running a cluster

_Coming soon._

## Design

_Coming soon. See `docs/`._

## License

_TBD._
