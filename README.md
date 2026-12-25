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
> Sharding works too: the keys are divided over several groups of servers.
> Groups can join and leave while clients read and write. Their data moves to
> where it belongs, and nothing is lost or done twice on the way.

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
several clusters, called data groups. Every key is in one of 64 shards, and
every shard belongs to one group. One more small cluster, the shard
controller, keeps the list of who owns what:

```bash
scripts/shards.sh start           # a shard controller and two groups, 3 nodes each
```

```bash
scripts/shards.sh cli put color blue     # goes to the group that owns the key
scripts/shards.sh cli get color
scripts/shards.sh cli query              # which group owns which of the 64 shards
scripts/shards.sh fill 200
scripts/shards.sh status                 # about half of the keys in each group
curl -L 127.0.0.1:8711/kv/color          # group 1: "wrong group: shard 41 belongs to group 2"
```

Add a group, and it takes over its share. Remove one, and the others take
over what it had:

```bash
scripts/shards.sh add g3          # starts 3 more nodes; 21 shards move to them
scripts/shards.sh cli get color   # still there, maybe in another group
scripts/shards.sh kill-leader g3  # a crash; also c (the controller), g1 and g2
scripts/shards.sh remove g2       # its shards move away, and then it is shut down
scripts/shards.sh status
scripts/shards.sh clean
```

Or watch all of it in one go, with a client that keeps writing while the
shards move. It takes about ten seconds:

```bash
scripts/shards.sh show-move
```

What you can rely on:

- **Never do two groups serve the same shard.** The old owner stops before the
  new one starts. In between, the shard is away for a moment. We measured the
  slowest read of each shard that moved, with all nodes on one laptop: typically
  0.06 seconds with little data in it (at most 0.1), and 0.2 seconds with 1 MB
  (at most 0.7). All other shards keep working.
- **Nothing is lost, and nothing is done twice.** A shard moves with all of its
  keys, and with what recognises retried requests. The old owner deletes its
  copy only after the new one has saved it on a majority of its nodes.
- **Every step is in a Raft log.** Nodes can crash and leaders can change in the
  middle of a move. It goes on where it was.
- **You are told when a group can go.** After `quorum-cli leave 2`, keep the
  nodes of group 2 running until the command says `SAFE TO SHUT DOWN`. It
  comes back only then. `quorum-cli status` says the same, at any time.

What to know before you use it: a new group must be running before it joins
(`quorum-cli join` checks that), because the next change has to wait until
every shard has moved. The last group cannot leave. Every group gets an equal
share, however big its machines are. And no operation can cover several keys.

One known weakness is not only about sharding: reads slow down writes, and the
other way round. Every read makes the leader send again all log entries that are
still on their way to its followers. The answers stay correct, but the bigger
the values and the more clients, the slower it gets.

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
  shard to one group. A group refuses keys of shards that it does not serve
  ("wrong group"), so a client with an old list cannot read or write in the
  wrong place: it finds out where the shard is now and retries.
- When groups join or leave, the shard controller makes a new numbered
  configuration that moves as few shards as possible. The groups follow these
  one at a time, in order. For each shard that moves, the old owner goes on
  serving it until the new one is ready, then stops, sends its copy in pieces,
  and deletes it once the new owner has it all. Each step is an entry in a
  group's Raft log.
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
go run ./cmd/quorum-sim -data-groups 3 -seed 7 -ops 10    # ... and of three data groups that join, leave and move shards
go run ./cmd/quorum-sim -data-groups 3 -seed 7 -check     # the same under crashes, power cuts and partitions: PASS
go run ./cmd/quorum-sim -data-groups 3 -seed 2 -check -bugs delete-too-early # a group loses data while it moves: FAIL
go test -v -run PlantedBugs ./sim                        # each planted bug is caught
make sim-seeds SEEDS=10000                               # 10,000 seeds per profile
```

A failing run prints its seed and the command that replays it exactly.

## Layout

| Path | Purpose |
|------|---------|
| `raft/` | Pure Raft logic: no network, disk or clock inside |
| `storage/` | Write-ahead log, Raft persistence and snapshots |
| `transport/` | gRPC between nodes |
| `kv/` | Key-value map and exactly-once client sessions |
| `replica/` | Pure core that replicates a state machine with Raft; shared by the server and the simulator |
| `shard/` | Which group owns which keys: the shard controller's state machine and its rebalancing |
| `group/` | The state machine of a data group: a key-value store per shard, and how shards move from group to group |
| `server/` | Runs one node (key-value store, shard controller or data group): the Raft loop and the HTTP API |
| `client/` | Go client library: for one cluster, for a shard controller, and for a sharded Quorum |
| `sim/` | Deterministic simulator (fake network, disks, clock and clients; one seed) |
| `checker/` | Linearizability checks with Porcupine |
| `demo/` | Browser demo: a static page around the simulator, compiled to WebAssembly |
| `web/` | Placeholder |
| `proto/` | Protobuf definitions and generated gRPC code |
| `cmd/quorum-server/` | Server binary |
| `cmd/quorum-cli/` | Command-line client |
| `cmd/quorum-bench/` | Benchmark tool: a placeholder, not written yet |
| `internal/demo/` | The browser demo's cluster and controls, in plain Go |
| `cmd/quorum-wasm/` | The bridge between that Go code and JavaScript |
| `cmd/quorum-sim/` | Runs a simulated cluster: prints its story, or checks it (`-check`) |
| `scripts/` | `cluster.sh`: a local five-node cluster; `shards.sh`: a local shard controller and up to three data groups, with a tour of a move |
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
