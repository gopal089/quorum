# Quorum

A fault-tolerant distributed key-value store written in Go, built on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf) implemented from
scratch (no Raft libraries).

**[Try the live demo](https://gopal089.github.io/quorum/)**: kill the leader of a
five-node cluster in your browser and watch it recover.

> Status: a working five-node cluster. Leader election, log replication,
> crash-safe storage, snapshots and log compaction, InstallSnapshot,
> ReadIndex reads, PreVote, CheckQuorum, gRPC between nodes, exactly-once
> client requests and Prometheus metrics all run on real servers. A
> deterministic simulator runs the same code through partitions, crashes
> and power cuts, and Porcupine checks every simulated client history for
> linearizability.
>
> In progress: sharding. A shard controller and several data groups run,
> and each group serves only its own keys. Moving data between groups comes
> next.

## Browser demo

Kill the leader, cut the network, and watch the cluster recover, in a web
page. It is the real Quorum Raft code, compiled to WebAssembly and running in
your browser with a simulated network. It is live at
<https://gopal089.github.io/quorum/>, or run it locally:

```bash
make demo-serve                   # then open http://localhost:8090
```

`make demo` leaves a folder of static files in `demo/` that any web host can
serve; there is no backend. Every push to `main` publishes it to GitHub Pages. (Needs python3 only for the local web server.)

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
curl localhost:8083/metrics       # Prometheus metrics: term, commit index, log size, latencies...
```

Watch snapshots keep the log small, and a node catch up from one:

```bash
QUORUM_FLAGS="-snapshot-every 200" scripts/cluster.sh start
scripts/cluster.sh fill 2000      # write 2,000 keys
bin/quorum-cli status             # SNAPSHOT and LOG columns: the log stays small
scripts/cluster.sh kill 4
scripts/cluster.sh fill 2000
scripts/cluster.sh start-node 4   # n4 installs the leader's snapshot
curl -s localhost:8084/metrics | grep snapshots_total
scripts/cluster.sh clean
```

### Several groups (sharding)

One cluster stores every key on every node. To grow, divide the keys over
several clusters, called data groups. One more small cluster, the shard
controller, decides which group stores which keys:

```bash
scripts/shards.sh start           # a shard controller and two groups, 3 nodes each
```

```bash
scripts/shards.sh cli put color blue     # goes to the group that owns the key
scripts/shards.sh cli get color
scripts/shards.sh cli query              # which group owns which of the 64 shards
scripts/shards.sh fill 200
scripts/shards.sh status                 # about half of the keys in each group
curl -i 127.0.0.1:8711/kv/color          # group 1: "wrong group: shard 41 belongs to group 2"
scripts/shards.sh kill-leader g2         # also c (the controller) and g1
scripts/shards.sh cli get color          # still there
scripts/shards.sh clean
```

**Limit: data cannot move between groups yet.** So the groups of the first
`join` store everything, for good. You can add and remove groups after that,
and `query` shows the result, but all groups and clients stay on the first
configuration. Otherwise a shard's new owner would answer from an empty
store, and data would seem lost. Name all your groups in one `join` (the
script does), and keep a group running even after it has left.

### With Docker

```bash
docker compose -f deploy/docker-compose.yml up --build -d
go run ./cmd/quorum-cli status                              # same ports, 8081-8085
docker compose -f deploy/docker-compose.yml kill node1      # SIGKILL a node
docker compose -f deploy/docker-compose.yml logs -f        # watch elections and leader changes
docker compose -f deploy/docker-compose.yml down -v         # stop and delete the data
```

## How it works

- Every write becomes an entry in the Raft log. It is answered once a
  majority of the nodes has saved it (with fsync) and it has been applied.
- Reads use ReadIndex: the leader confirms with one round of heartbeats
  that it is still the leader, then answers from memory. Linearizable, and
  no disk write.
- Each node snapshots its data every 1,000 entries (`-snapshot-every`) and
  discards the log the snapshot covers, so memory, disk and restart time
  stay bounded. A follower too far behind gets the leader's snapshot,
  streamed in chunks.
- PreVote keeps a node that was cut off from disrupting the cluster when
  it returns; CheckQuorum makes a cut-off leader step down.
- A node always saves its state before it sends any message, so a crash,
  even a power cut, never makes it break a promise.
- Clients tag requests with a client ID and sequence number. A retried
  request is applied at most once.
- With several data groups, each key belongs to one of 64 shards, and each
  shard to one group. A group refuses keys of other groups' shards ("wrong
  group"), so a client with an old list cannot read or write in the wrong
  place: it reads the list again and retries.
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
go run ./cmd/quorum-sim -seed 133 -check -bugs stale-read # a planted bug that Porcupine catches: FAIL
go run ./cmd/quorum-sim -controller -seed 31 -ops 14      # the story of a run of the shard controller
go run ./cmd/quorum-sim -data-groups 2 -seed 10 -ops 8    # ... and of a shard controller with two data groups
go run ./cmd/quorum-sim -data-groups 3 -seed 7 -check     # four clusters under crashes and partitions: PASS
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
| `replica/` | Pure core that replicates a state machine with Raft; shared by the server and the simulator |
| `shard/` | Which group owns which keys: the shard controller's state machine and its rebalancing |
| `group/` | The state machine of a data group: a key-value store that serves only the shards it owns |
| `server/` | Runs one node (key-value store, shard controller or data group): the Raft loop and the HTTP API |
| `client/` | Go client library: for one cluster, for a shard controller, and for a sharded Quorum |
| `sim/` | Deterministic simulator (fake network, disks, clock and clients; one seed) |
| `checker/` | Linearizability checks with Porcupine |
| `demo/` | Browser demo: a static page around the simulator, compiled to WebAssembly |
| `web/` | Placeholder |
| `proto/` | Protobuf definitions and generated gRPC code |
| `cmd/quorum-server/` | Server binary |
| `cmd/quorum-cli/` | Command-line client |
| `cmd/quorum-bench/` | Benchmark tool |
| `internal/demo/` | The browser demo's cluster and controls, in plain Go |
| `cmd/quorum-wasm/` | The bridge between that Go code and JavaScript |
| `cmd/quorum-sim/` | Runs a simulated cluster: prints its story, or checks it (`-check`) |
| `scripts/` | `cluster.sh`: a local five-node cluster; `shards.sh`: a local shard controller and two data groups |
| `deploy/` | Dockerfile and docker-compose |
| `docs/` | Documentation, including `LEARN.md` |

## Development

```bash
make build   # compile everything into ./bin
make test    # run tests
make race    # run tests with the race detector
make bench   # run benchmarks
make sim     # print the story of a simulated run
make sim-check SEED=133 BUGS=stale-read  # check one simulated run (here with a planted bug)
make sim-seeds SEEDS=10000 FIRST=1     # run the simulator suites on more seeds
make demo    # build the browser demo into ./demo
make proto   # regenerate the gRPC code (needs protoc)
```

## License

MIT, copyright (c) 2026 Gopal Tenneti. See [LICENSE](LICENSE).
