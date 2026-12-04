# Quorum

A fault-tolerant distributed key-value store written in Go, built on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf) implemented from
scratch (no Raft libraries).

> Status: early development. The project skeleton is in place; Raft and the
> rest of the system are being built step by step.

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

## Running a cluster

_Coming soon._

## Design

_Coming soon. See `docs/`._

## License

_TBD._
