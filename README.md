# Quorum

A fault-tolerant distributed key-value store written in Go, built on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf) implemented from
scratch (no Raft libraries).

> Status: a working five-node cluster. Leader election, log replication,
> crash-safe storage, gRPC between nodes, and exactly-once client requests
> all run on real servers. A deterministic simulator runs the same code
> through partitions, crashes and power cuts, and Porcupine checks every
> simulated client history for linearizability. Next: snapshots, then
> faster reads.

## Quick start

Requires Go 1.27 or newer.

```bash
scripts/cluster.sh start          # build and start 5 nodes on 127.0.0.1:8081-8085
```

```bash
bin/quorum-cli put color blue     # OK
bin/quorum-cli get color          # blue
bin/quorum-cli status             # every node's role, term and commit index
```

Kill the leader and watch the cluster carry on:

```bash
scripts/cluster.sh kill-leader    # SIGKILL: a crash, no cleanup
bin/quorum-cli put after-crash yes
bin/quorum-cli status             # a new leader in a higher term
bin/quorum-cli get color          # still blue
scripts/cluster.sh start-node 3   # bring a node back; it catches up
scripts/cluster.sh clean          # stop everything and delete the data
```

Any node accepts requests; followers redirect to the leader, so with curl
use `-L`:

```bash
curl -L -X PUT -d blue localhost:8081/kv/color
curl -L localhost:8082/kv/color
curl localhost:8083/status
```

### With Docker

```bash
docker compose -f deploy/docker-compose.yml up --build -d
go run ./cmd/quorum-cli status                              # same ports, 8081-8085
docker compose -f deploy/docker-compose.yml kill node1      # SIGKILL a node
docker compose -f deploy/docker-compose.yml logs -f        # watch elections and leader changes
docker compose -f deploy/docker-compose.yml down -v         # stop and delete the data
```

## How it works

- Every request becomes an entry in the Raft log. It is answered once a
  majority of the nodes has saved it (with fsync) and it has been applied.
- A node always saves its state before it sends any message, so a crash,
  even a power cut, never makes it break a promise.
- Clients tag requests with a client ID and sequence number. A retried
  request is applied at most once.
- The Raft and key-value logic (`raft/`, `replica/`) is pure: no network,
  disk or clock inside. So a deterministic simulator can run the very same
  code with simulated clients, through partitions, crashes and power cuts.
  It checks Raft's safety properties during every run, and every client
  history for linearizability. CI runs 1,000 seeds per profile on every
  push, and 100,000 new seeds every week.

`docs/LEARN.md` explains every part step by step.

## Testing

```bash
make race                                                # every test, with the race detector
go run ./cmd/quorum-sim -seed 7 -check                   # one simulated run, fully checked: PASS
go run ./cmd/quorum-sim -seed 14 -check -bugs stale-read # a planted bug that Porcupine catches: FAIL
go test -v -run PlantedBugs ./sim                        # each planted bug is caught
make sim-seeds SEEDS=10000                               # 10,000 seeds per profile
```

A failing run prints its seed and the command that replays it exactly.

## Layout

| Path | Purpose |
|------|---------|
| `raft/` | Pure Raft logic: no network, disk or clock inside |
| `storage/` | Write-ahead log, Raft persistence, and (later) snapshots |
| `transport/` | gRPC between nodes |
| `kv/` | Key-value map and exactly-once client sessions |
| `replica/` | Pure KV-on-Raft core shared by the server and the simulator |
| `server/` | Runs one node: the Raft loop and the HTTP API |
| `client/` | Go client library |
| `sim/` | Deterministic simulator (fake network, disks, clock and clients; one seed) |
| `checker/` | Linearizability checks with Porcupine |
| `web/` | Browser demo |
| `proto/` | Protobuf definitions and generated gRPC code |
| `cmd/quorum-server/` | Server binary |
| `cmd/quorum-cli/` | Command-line client |
| `cmd/quorum-bench/` | Benchmark tool |
| `cmd/quorum-sim/` | Runs a simulated cluster: prints its story, or checks it (`-check`) |
| `scripts/` | `cluster.sh`: a local five-node cluster |
| `deploy/` | Dockerfile and docker-compose |
| `docs/` | Documentation, including `LEARN.md` |

## Development

```bash
make build   # compile everything into ./bin
make test    # run tests
make race    # run tests with the race detector
make bench   # run benchmarks
make sim     # print the story of a simulated run
make sim-check SEED=14 BUGS=stale-read  # check one simulated run (here with a planted bug)
make sim-seeds SEEDS=10000 FIRST=1     # run the simulator suites on more seeds
make proto   # regenerate the gRPC code (needs protoc)
```

## License

MIT, copyright (c) 2026 Gopal Tenneti. See [LICENSE](LICENSE).
