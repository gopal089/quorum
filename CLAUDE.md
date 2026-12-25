# Quorum: rules for every session

Quorum is a fault-tolerant distributed key-value store in Go, built on Raft
implemented from scratch. Module path: `github.com/gopal089/quorum`.
No Raft libraries (no etcd/raft, hashicorp/raft, dragonboat, etc.).

## Code quality

- Build everything in this project, including `raft/`, `storage/` and `sim/`,
  with production-quality Go code: clear names, doc comments on exported
  identifiers, wrapped errors (`fmt.Errorf("...: %w", err)`), no panics for
  recoverable errors, no data races, `gofmt`/`go vet` clean.

## Raft rules

- Follow Figure 2 of the Raft paper (https://raft.github.io/raft.pdf) exactly.
  When code implements a Figure 2 rule, cite it in a comment
  (e.g. `// Figure 2, AppendEntries receiver rule 3`).
- `raft/` must stay pure: no network, disk, clock, goroutines or
  `time`/`os`/`net` usage inside. All randomness comes from an injected
  source so the simulator stays deterministic.
- `raft/` exposes an API like etcd's raft library:
  - `Tick()` advances logical time by one tick (drives election and
    heartbeat timeouts).
  - `Step(Message)` feeds in a message received from another node.
  - `Propose(cmd)` asks the leader to append a client command.
  - `Ready()` returns what the caller must do now: HardState to persist,
    entries to persist, messages to send, committed entries to apply,
    snapshot to install.
  - `Advance()` tells raft the last `Ready` has been fully handled.
- Always save HardState and log entries to disk BEFORE sending messages.
  The required order for handling a `Ready` is:
  1. persist HardState + entries (and snapshot) and fsync,
  2. send messages,
  3. apply committed entries to the state machine,
  4. call `Advance()`.

## Tests

- Write tests for everything you build (table-driven where it fits;
  simulator-driven tests for cluster behavior).
- Run `go test -race ./...` before finishing any task and fix all failures.
  Also keep `go vet ./...` and `go build ./...` clean.

## Learning notes

- After each task, append a section to `docs/LEARN.md` explaining in simple,
  beginner-friendly language what was built, why each part exists, and how it
  works, with small examples. Append only; never rewrite earlier sections.

## Git

- Never run `git push`, and do nothing else that changes GitHub: no releases,
  remote tags or branches, pull requests, issues, settings or workflow runs.
  The user does all of that. Reading from GitHub is fine. When something is
  ready, give the user the exact commands, in order.
- Commit your own work locally. Make small, meaningful commits as you go, one
  per logical step (e.g. "Add WAL record format", "Add crash recovery tests"),
  with clear messages.
- Before each commit, run `go test -race ./...` and commit only if it passes.
- Never add AI co-author lines, "Generated with" lines or any AI attribution
  to commits, PR descriptions or files.
- Work on one branch per extension (such as `sharding`), however many prompts
  it takes. Merge it into main only when the whole extension is finished and
  all tests pass. Then create an annotated tag locally (v1.1, v1.2, v2.0),
  write the release notes to a file, and give the user the commands that push
  main and the tag, publish the GitHub Release and delete the merged branch.
- Never rewrite history that is already pushed.

## Finishing a task

- End with a short summary and the exact commands to try the result.

## Layout

| Path | Purpose |
|------|---------|
| `raft/` | Pure Raft logic: no network, disk or clock inside |
| `storage/` | Write-ahead log + snapshots |
| `transport/` | gRPC between nodes |
| `kv/` | Key-value map + duplicate filter |
| `replica/` | Pure core that replicates a state machine with Raft, shared by server and simulator: requests in, log entries, answers out |
| `shard/` | Key → shard mapping and the shard controller's state machine: numbered configurations, rebalancing, duplicate filter |
| `group/` | The state machine of a data group: a key-value store per shard, "wrong group" for all other shards, and the steps by which shards move; also what a group's leader decides (pure, shared by server and simulator) |
| `server/` | Wires one node together: key-value store, shard controller or data group |
| `client/` | Go client library |
| `sim/` | Deterministic simulator: fake network + fake clock + random seed |
| `checker/` | Linearizability checks with Porcupine |
| `web/` | Browser demo |
| `proto/` | Protobuf definitions and generated code |
| `cmd/quorum-server/`, `cmd/quorum-cli/`, `cmd/quorum-bench/`, `cmd/quorum-sim/` | Binaries |
| `scripts/` | Helper scripts: `cluster.sh` for a local five-node cluster, `shards.sh` for a shard controller and up to three data groups |
| `deploy/` | Docker and cluster configs |
| `docs/` | Documentation, including `LEARN.md` |

## Commands

```bash
make build   # go build ./... and binaries into ./bin
make test    # go test ./...
make race    # go test -race ./...
make bench   # benchmarks only
make vet     # go vet ./...
```
