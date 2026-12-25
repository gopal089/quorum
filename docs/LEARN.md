# Learning Quorum

This file grows one section per task. Each section explains what was built,
why it exists, and how it works, in plain language.

---

## 1. Project setup

### What we built

An empty but well-organized Go project. Nothing "does" anything yet; we set up
the rooms of the house before moving in the furniture.

### What is a Go module?

`go mod init github.com/gopal089/quorum` created `go.mod`. It names the
project, so code in one folder can import code in another:

```go
import "github.com/gopal089/quorum/raft"
```

Every folder with `.go` files is a **package**. A package is a unit of code
with its own name and its own public API (names starting with a capital letter
are public, like `raft.Step`; lowercase names are private).

### Why `doc.go` files?

Each package has a `doc.go` containing only a comment and a `package` line:

```go
// Package kv is the replicated key-value state machine ...
package kv
```

Go tools (`go doc`, pkg.go.dev) show that comment as the package's
description. It's also a reminder of what belongs in each folder.

### Why so many folders?

A distributed database is many small ideas stacked together. Keeping each
idea in its own package keeps it testable on its own:

```
client ──► server ──► raft      (decides the order of commands)
             │   ├──► storage   (remembers them on disk)
             │   ├──► transport (sends them to other nodes)
             │   └──► kv        (applies them: SET x=1)
             │
sim ─────► raft   (drives many raft nodes with a fake network and clock)
checker ─► histories from sim or real clusters (were the answers correct?)
```

The most important rule: **`raft/` is pure**. It never touches the network,
the disk or the clock. Instead, it's a function-like state machine:

- you call `Tick()` to say "one unit of time passed",
- you call `Step(msg)` to say "this message arrived",
- you call `Ready()` to ask "what should I do now?",
- you do it (save to disk, send messages, apply commands),
- you call `Advance()` to say "done".

Because raft never reads a real clock or socket, the simulator in `sim/` can
run five "nodes" in one process, drop and reorder messages, crash nodes,
and replay the exact same run from a random seed. When a bug appears, the
seed reproduces it every time.

### Why save to disk before sending messages?

Imagine a node votes for candidate A, sends "I vote for A", then crashes
before writing that vote to disk. It restarts, forgets, and votes for B in the
same term. Now two leaders could exist in one term, which Raft forbids.
Saving first (and `fsync`-ing) means a node never claims something it could
forget.

### `cmd/` folders

Folders under `cmd/` hold `package main` programs: each becomes a binary.
For now they print "not implemented yet". Go requires `func main()` in every
`main` package, which is why each has a small `main.go` next to `doc.go`.

### The Makefile

Shortcuts so you don't have to remember long commands:

| Command | Runs | Why |
|---------|------|-----|
| `make build` | `go build ./...` + binaries into `bin/` | Does everything compile? |
| `make test` | `go test ./...` | Do the tests pass? |
| `make race` | `go test -race ./...` | Do goroutines share memory unsafely? |
| `make bench` | `go test -run='^$' -bench=. -benchmem ./...` | How fast is it? (`-run='^$'` skips normal tests) |

`./...` means "this folder and every folder below it".

### The race detector

`-race` makes Go watch every memory access while tests run. If two
goroutines touch the same variable at the same time and at least one writes,
it reports a **data race**. Distributed systems code is full of goroutines,
so we run it on every change.

### Continuous integration

`.github/workflows/ci.yml` tells GitHub to run `go vet ./...` (finds suspicious
code) and `go test -race ./...` on every push. A red X on a commit means one
of them failed.

### Try it

```bash
make build
make test
go doc ./raft
```

---

## 2. A crash-safe single-server key-value store

### What we built

A real, working database, but only one server for now:

- `storage/`: a **write-ahead log (WAL)**, a file of records that survives crashes.
- `kv/`: a **command format** (PUT, GET, DELETE as bytes) and an in-memory
  **store** (a Go map) that changes only through `Apply(command)`.
- `server/`: glues them together and serves an **HTTP API**.
- `cmd/quorum-server`: the program you run, with `--data-dir` and `--addr`.

Here is what happens when you run `curl -X PUT -d blue localhost:8080/kv/color`:

```
HTTP request: PUT /kv/color  body "blue"
   │
   ▼
1. encode the command     PUT color=blue  →  13 bytes
2. WAL.Append + fsync     the bytes are now safely on disk
3. Store.Apply            GETs can now see color=blue
4. reply 204 No Content   the client now knows it's saved
```

The order of those four steps is the whole point of this chapter.

### What is a write-ahead log?

Think of a shopkeeper who writes every sale in a notebook, in pen,
**before** handing over the goods. If the cash register breaks, they can
rebuild the day's totals by reading the notebook from the first line.

- The Go map in memory is the cash register: fast, but gone when the
  process dies.
- The WAL is the notebook: every change is written there first. "Write-ahead"
  means exactly that: write to the log *ahead of* changing anything else.

When the server starts, it **replays** the log: it reads every record and
applies it, in order, to an empty map.

```
WAL on disk                     map after replaying each line
PUT color=blue          →       {color: blue}
PUT size=large          →       {color: blue, size: large}
PUT color=green         →       {color: green, size: large}
DELETE size             →       {color: green}
```

Same commands, same order, same result, every time. That property is called
**determinism**, and Raft depends on it later: every node replays the same
log and ends up with the same map.

### The record format

Records have different sizes, so each one starts with a small **header**
that says how long it is:

```
+-----------------+-------------------+----------------------+
| length (4 B)    | checksum (4 B)    | data (length bytes)  |
+-----------------+-------------------+----------------------+
```

Here are the real bytes from a demo run, viewed with `xxd data/quorum.wal`:

```
00000000: 0d00 0000 2f48 2611 0101 0563 6f6c 6f72  ..../H&....color
00000010: 0462 6c75 65 ...                         .blue
```

| Bytes | Meaning |
|-------|---------|
| `0d 00 00 00` | length = 13. Numbers are stored *little-endian*: lowest byte first, so `0d 00 00 00` is 0x0000000d = 13 |
| `2f 48 26 11` | CRC-32C checksum of the length and the data |
| `01` | command format version 1 |
| `01` | op 1 = PUT (2 = GET, 3 = DELETE) |
| `05` | key length 5 |
| `63 6f 6c 6f 72` | `color` |
| `04` | value length 4 |
| `62 6c 75 65` | `blue` |

The WAL only knows about the first two fields. To the WAL, the data is
just bytes. The `kv` package decides what the data means. That split is
deliberate. Later, Raft will store its own records (log entries, and its
"HardState": current term and vote) in the same WAL without changing it.

The key and value lengths use **uvarints** (variable-length integers):
small numbers take one byte, bigger ones take more. `5` is `05`, while `300`
is `ac 02`. Most keys are short, so this saves space.

The version byte exists so we can change the format one day without
confusing old records with new ones.

### Why fsync?

When a program calls `write()`, the operating system copies the data into
memory (the **page cache**) and returns immediately. It writes to the disk
later, when it feels like it:

```
your program ──write()──► OS page cache (RAM) ──later──► disk
                          ▲
                          a power cut here loses the data
```

`fsync` means "don't return until this file's data is really on the disk."
On macOS, Go's `File.Sync` uses `F_FULLFSYNC`, which also tells the drive
to flush its own internal cache. Plain `fsync` on macOS skips that step.

fsync is slow: about **4 ms** on this Mac. If every write waits for its own
fsync, one server can do only about 250 writes per second. The fix is
**batching**: `Append(r1, r2, ..., r16)` writes 16 records with one fsync.
The benchmark (`make bench`) shows 16 records per call cost about the same
time as 1. Raft will use this later.

Creating a file has a hidden trap. The file's *name* lives in its directory,
and fsyncing the file does not save the directory. So the WAL also fsyncs
the directory when it opens the file (`storage.SyncDir`).

**kill -9 vs. power loss.** When a process is killed, the operating system
keeps running, so everything already in the page cache still reaches the
disk. A `kill -9` test therefore proves that we never depend on a clean
shutdown: no data waits in our own process's memory to be saved "on exit".
It cannot prove that fsync works. Only pulling the plug can. We test the
*effects* of a power cut instead (half-written and damaged records) by
writing broken files directly in `storage/wal_test.go`.

### Why checksums?

A crash in the middle of a write can leave the end of the file in a messy
state:

- half a header,
- a full header but only half the data,
- a record-sized region full of zeros or old garbage (disks may write pages
  out of order, so the size can be updated before the data).

There's also plain **bit rot**: one bit flips on the disk. A single flipped
bit turns `b` (`0x62`) into `c` (`0x63`), and suddenly your value is `clue`
instead of `blue`. Without a checksum, the server would believe it.

A **CRC-32C checksum** is a 4-byte fingerprint of the bytes. Change any bit
and the fingerprint changes. The chance that random damage still matches
is about 1 in 4 billion. On read, we recompute the fingerprint and compare.

Our checksum covers the **length too**, not just the data. Here's why:
imagine the file ends in a run of zeros. A header of zeros means "length 0,
checksum 0". If the checksum covered only the data, an empty record's
checksum would be 0, and the zeros would look like an endless series of
valid empty records! With the length included, the correct checksum for
"length 0" is `0x48674bc7`, so zeros are caught.

### How recovery works

Say the server crashed while writing a fourth record:

```
offset 0      21         49         66
       [rec 1][rec 2    ][rec 3    ][hdr|5 bytes]   ← the crash hit here
                                     header says 16 data bytes
```

`ReadAll` walks the file one record at a time:

1. Read the 8-byte header. (Fewer than 8 bytes left? Stop.)
2. Are there `length` bytes left? (No? Stop: it's a half-written record.)
3. Read the data and recompute the checksum. (Mismatch? Stop.)
4. Keep the record and move to the next.

At record 4, step 2 fails: the header promises 16 bytes, but only 5 exist.
So `ReadAll` returns records 1–3, **cuts the file back to 66 bytes**, and
fsyncs. The server logs it:

```
level=WARN msg="cut off damaged end of write-ahead log" bytes=13 reason="incomplete record at offset 66: 5 of 16 data bytes present"
```

Two questions to understand here:

- **Why is dropping the tail safe?** A write is acknowledged only *after*
  its fsync finishes. A half-written record never finished its fsync, so no
  client was ever told "saved". Losing it breaks no promise.
- **Why cut the file instead of just skipping the garbage?** New records go
  at the end of the file. If the garbage stayed, they'd land *after* it, and
  the next recovery would stop at the garbage and never reach them. That's
  also why `Append` refuses to run before `ReadAll` (`ErrNotRead`).

**A known trade-off:** damage in the *middle* of the file (bit rot in an old
record) is handled the same way. That record and everything after it are
dropped, including writes that were acknowledged. Some databases refuse to
start in that situation and ask a human, because silently losing data is
worse than stopping. We use the simpler rule for now and log a warning
saying exactly what was cut and why.

### The order of a write: log → apply → reply

Each step has to happen in this order. Here's what goes wrong otherwise:

| If we... | Then... |
|---|---|
| replied before logging | the client hears "saved", the server crashes, the write is gone |
| applied before logging | another client could read `blue`, then a crash makes `blue` vanish: a value someone *saw* disappears |

One more subtle rule: two writes to the same key at the same time. Say
request A logs `red` and request B logs `green`, in that order. If memory
applied them in the opposite order, the live value would be `red`, but
after a restart, replay would give `green`. The server would change its
mind after a crash! So `server.write` holds a mutex (`writeMu`) around
"append, then apply". The log order always equals the memory order.

### The store and its commands

`kv.Store` is a Go map protected by a lock, and the only way to change it is
`Apply(Command)`. Three small details:

- **Validation:** keys must be 1 byte to 4 KiB and values at most 1 MiB.
  GET and DELETE carry no value. Invalid commands are rejected *before*
  they reach the log, so the log only ever holds commands that can be
  replayed.
- **Copies:** `Apply` stores a *copy* of the value, and GET returns a copy.
  Otherwise a caller reusing its buffer could silently change the stored
  data.
- **Strict decoding:** if a record passes its checksum but isn't a valid
  command (a bug, or a file from some other program), the server refuses to
  start instead of guessing.

### The HTTP API

| Request | Result |
|---------|--------|
| `PUT /kv/{key}` with the value as the body | `204 No Content` (saved) |
| `GET /kv/{key}` | `200` with the value, or `404` |
| `DELETE /kv/{key}` | `204` (also when the key didn't exist) |
| `GET /healthz` | `200 ok` |

Keys can contain slashes: `/kv/users/42/name` has the key `users/42/name`.
Errors: `400` for a bad key, `413` for a value over 1 MiB, `500` if the
disk failed (after which the server rejects writes until it's restarted),
and `503` while shutting down.

### One server per data directory

If two servers wrote to the same WAL, their records would interleave into
garbage. So the WAL takes an exclusive **file lock** (`flock`). A second
server on the same `--data-dir` exits with "WAL is already open elsewhere".
The kernel releases the lock automatically when a process dies, even from
`kill -9`, so a crash never leaves a stale lock behind.

### How it's tested

- **Damaged-tail table test:** 11 kinds of damage (half headers, half data,
  zero-filled tails, flipped bits, impossible lengths…). Each must recover
  the right records, cut the file, and accept new appends afterwards.
- **Fuzz tests:** Go's fuzzer throws random bytes at `ReadAll` and at the
  command decoder. Nothing may crash, and whatever is accepted must survive
  a round trip.
- **Crash tests** (`cmd/quorum-server/crash_test.go`): the test binary
  starts *itself* as a real server process (a common Go trick, controlled by
  an environment variable), writes 100 keys, sends `SIGKILL`, restarts and
  checks all 100. Another test kills the server while 8 clients are
  writing. Every acknowledged write must survive. A write that was in
  flight may or may not be saved, and both are fine, because nobody was told
  it succeeded.
- **Checking the test itself:** we broke the server on purpose (skipped the
  WAL) and confirmed the crash test fails. A test that can't fail proves
  nothing.

### Try it

```bash
make build
./bin/quorum-server --data-dir data
```

In a second terminal:

```bash
curl -i -X PUT -d blue localhost:8080/kv/color
curl localhost:8080/kv/color
xxd data/quorum.wal
```

---

## 3. Raft leader election and a deterministic simulator

### What we built

- `raft/`: the **election** half of Raft: roles, terms, voting and heartbeats.
  It's a pure state machine, with no network, disk, clock or goroutines inside.
- `sim/`: a **simulator** that runs a whole 5-node cluster inside one Go
  program, with a fake clock and a fake network that loses, delays and
  reorders messages and crashes nodes. One number, the **seed**, decides
  everything that happens.
- `cmd/quorum-sim`: prints the story of one simulated run in plain English.

### The problem elections solve

A cluster needs exactly **one** server in charge, the **leader**, to decide
the order of writes. If the leader dies, the others must pick a new one
quickly. They must **never** end up with two leaders at the same time,
because two leaders could accept conflicting writes.

### Roles

Every node is always in one of three roles:

```
              timer runs out:               votes from a
              start an election             majority
  FOLLOWER ─────────────────────► CANDIDATE ─────────────► LEADER
     ▲                             │      │                  │
     │   hears from the leader,    │      │ timer runs out    │
     │   or sees a higher term     │      └──► try again,     │
     └─────────────────────────────┘           next term      │
     ▲                                                        │
     └───────────────── sees a higher term ───────────────────┘
```

- A **follower** is passive. It answers leaders and candidates.
- A **candidate** is asking for votes to become leader.
- A **leader** sends regular **heartbeats** (empty AppendEntries messages)
  that say "I'm still here". Followers that hear them don't start elections.

### Terms

Time is divided into numbered **terms**, like numbered governments: term 1,
term 2, term 3… Each election starts a new term, and **each term has at most
one leader**. Every message carries the sender's term. Two rules use it:

- **Higher term in any message?** You're behind. Adopt that term and become a
  follower. Example from a real run: n5 crashed while it was leader of term
  2. When it restarted, the others were already in term 3. The first heartbeat
  it received carried term 3, so it quietly became a follower.
- **Lower term?** That message is old news from an outdated node. Refuse it,
  and reply with your own term so the sender learns it's behind.

### Voting rules

A node grants its vote only if **all** of these hold (Figure 2 of the paper,
RequestVote receiver rules):

1. The candidate's term is not older than the voter's.
2. The voter hasn't voted for someone **else** in this term. One vote per
   term, and that vote is saved to disk (the `HardState`) **before** the
   reply is sent. A node that crashes and restarts still remembers who it
   voted for.
3. The candidate's log is **at least as up to date** as the voter's. Compare
   the *term* of the last entry first. If those are equal, compare the log
   *length*:

| Voter's log ends at | Candidate's log ends at | Vote? | Why |
|---|---|---|---|
| index 2, term 3 | index 10, term 2 | no | older last term, however long |
| index 3, term 2 | index 2, term 2 | no | same term, shorter log |
| index 3, term 2 | index 3, term 2 | yes | identical |
| index 3, term 2 | index 1, term 3 | yes | newer last term wins |

Rule 3 doesn't matter much yet, because the logs aren't replicated until
prompt 4. Then it becomes vital: it guarantees a new leader already has
every committed entry.

**Why a majority means at most one leader per term:** in a 5-node cluster,
a winner needs 3 votes. Any two groups of 3 out of 5 share at least one
node. That node votes only once per term, so two candidates can never both
collect 3 votes in the same term.

### Why random timeouts

If every follower waited exactly 10 ticks, they would all become candidates
at once. Each would vote for itself, nobody would get a majority, and that
could repeat forever. That's a **split vote**. So each node waits a
**random** 10–19 ticks, and a fresh random time after every reset. Usually
one node wakes up first and collects its votes before anyone else wakes up.

Sometimes two nodes still wake up together. Here it is happening in a real
run (`go run ./cmd/quorum-sim -seed 5`), while n4 is crashed:

```
tick  212  n1 ... becomes a candidate for term 3, votes for itself ...
tick  212  n2 ... becomes a candidate for term 3, votes for itself ...
tick  213  n5 votes for n1 in term 3
tick  214  n3 votes for n2 in term 3
tick  214  n5 refuses to vote for n2 in term 3: it already voted for n1
tick  215  n3 refuses to vote for n1 in term 3: it already voted for n2
```

The votes split 2 against 2. Neither candidate reaches 3, so term 3 has **no
leader**. That's allowed: "at most one", not "exactly one". The random
timers break the tie in the next round:

```
tick  226  n3 ... becomes a candidate for term 4 ...
tick  228  n1 steps down to follower: was candidate, n3 is already in term 4
tick  228  n1 votes for n3 in term 4
tick  229  n2 steps down to follower: was candidate, n3 is already in term 4
tick  232  n3 wins term 4 with votes from n2, n3 and n5 and becomes LEADER
```

### Why `raft/` is pure

`raft.Node` never reads the clock, opens a socket, touches a file or starts a
goroutine. The code around it drives it:

```go
node.Tick()        // "one tick of time passed"
node.Step(msg)     // "this message arrived"
if node.HasReady() {
    rd := node.Ready()
    save(rd.HardState, rd.Entries) // 1. to disk, fsync
    send(rd.Messages)              // 2. only after saving!
    apply(rd.CommittedEntries)     // 3.
    node.Advance()                 // 4. "done"
}
```

That design buys us three things:

- **Exact unit tests.** A test can say "tick exactly 10 times, then deliver
  this vote" and check precisely what happens. No sleeps, no timing luck.
- **Speed.** Simulated time costs nothing. The safety test below runs 1,000
  clusters for 500 ticks each in about one second.
- **Determinism.** Given the same inputs in the same order, `raft` does the
  same thing every time. Even its randomness (the election timers) comes
  from a random generator passed in from outside.

A test (`TestPackageIsPure`) reads `raft/`'s source files and fails if they
import `time`, `os`, `net`, `sync` or a random package, or contain a `go`
statement.

### How the simulator works

Each tick, the simulator does three things:

1. **Faults:** crashed nodes whose downtime is over restart; then crashes
   may happen (a random node, or "the leader every 100 ticks").
2. **Network:** every message whose delay has passed is delivered. Each
   message is lost with some probability (5% by default) or delayed by a
   random 1–3 ticks. Different delays mean messages can **overtake** each
   other.
3. **Clock:** every running node gets `Tick()`.

When a node has a `Ready`, the simulator handles it like a real server:
copy `HardState` and entries to the node's fake **disk**, then put the
messages on the network. A **crash** throws the node object away and keeps
only its disk. A **restart** builds a new node from that disk, which is why
a restarted node remembers its term and vote.

**Seeds.** Every random choice (message loss, delays, crash times, each
node's election timer) comes from one random generator started from a
seed. Same seed, same choices, same story, every time. When a test fails,
it prints the seed and a command that replays the exact failing run:

```
seed 1: tick 20  SAFETY VIOLATION: n2 voted for both n1 and n3 in term 1
replay: go run ./cmd/quorum-sim -seed 1 -drop 0.2 -max-delay 6 -crash-rate 0.03 ...
```

A timing bug in a real cluster might happen once a month and never again
while you watch. In the simulator it happens every time you replay that seed.

The simulator also acts as a **referee**. It watches every vote and every
election and records a `SAFETY VIOLATION` if any node votes twice in one
term or any term gets two leaders.

### How it's tested

- **Vote rules (unit tests):** stale term, already voted, same candidate
  retrying, every log comparison case from the table above, and a vote that
  must be in the same `Ready` as its reply, so it's saved before it's sent.
- **Election safety:** 1,000 seeds of chaos: 20% of messages lost, delays of
  1–6 ticks, random crashes of *any* node (sometimes most of the cluster),
  and the leader crashed every 40 ticks. Totals: 45,425 elections, 22,081
  crashes and 16,347 terms where two or more candidates competed. **Zero
  violations.**
- **Liveness:** crash the leader, measure how long until a new one is
  elected, and repeat 1,500 times. Average 19.9 ticks, worst 89, allowed
  200. Random timers mean there's no mathematical upper limit, so we
  measured: across 100,000 leader crashes, half took 17 ticks or less,
  99.99% took 97 or less, and the slowest took 121.
- **Determinism:** each seed is run twice, and the two event logs must be
  identical, letter for letter.
- **No majority, no leader:** with 3 of 5 nodes crashed, the 2 survivors
  keep trying but never elect anyone.

**We planted a bug to prove the safety test works.** One changed line let a
follower vote again in a term where it had already voted. The safety test
failed on **all 1,000 seeds**. The "two leaders" check alone caught it on
684 of them, like this:

```
tick  134  SAFETY VIOLATION: n1 voted for both n2 and n3 in term 4
tick  135  SAFETY VIOLATION: n4 voted for both n2 and n3 in term 4
tick  139  n2 wins term 4 with votes from n2, n4 and n5 and becomes LEADER
tick  140  n3 wins term 4 with votes from n1, n3 and n4 and becomes LEADER
tick  140  SAFETY VIOLATION: two leaders in term 4: n2 and n3
```

n1 and n4 each voted twice, so both candidates reached 3 votes. Then we
removed the bug, and the tests pass again.

### What's next

Heartbeats are empty for now. In prompt 4 the same AppendEntries messages
will carry log entries. Then the "log at least as up to date" voting rule
starts protecting real data.

### Try it

```bash
go run ./cmd/quorum-sim -seed 42
go run ./cmd/quorum-sim -seed 5
go run ./cmd/quorum-sim -seed 7 -drop 0.3 -crash-rate 0.02 -ticks 500
go test -v -run 'TestElectionSafety|TestLiveness' ./sim
```

---

## 4. Raft log replication and commit

### What we built

Section 3 gave us a leader. Now the leader does its real job: it takes
client writes, copies them to the followers, and decides when a write is
**committed**, meaning safe forever, so every node can apply it.

- `raft/`: AppendEntries with the consistency check, `nextIndex` and
  `matchIndex`, fast backup, the commit rule, and the start-of-term no-op.
- `sim/`: nodes save entries to their fake disk, apply committed entries,
  and clients send writes. The simulator now referees all four of Raft's
  safety properties.
- `quorum-sim -writes 20`: the story now shows writes, replication and
  commits.

### The log

Every node keeps a **log**: a numbered list of entries. Each entry
remembers the **term** of the leader that created it:

```
index:   1      2        3        4
       [no-op][k3=7   ][k1=2   ][k3=9   ]
term:    1      1        1        2
```

The leader adds client writes to the end of its log and sends them to the
followers in AppendEntries messages. Once a write is committed, every node
applies it to its state machine (here, a map of keys to values), in index
order. Same entries in the same order on every node means the same data on
every node.

### The consistency check

Each AppendEntries says "here are new entries, and the entry just before
them is index `prevLogIndex` from term `prevLogTerm`". A follower accepts
only if its own log has exactly that entry (Figure 2, receiver rule 2):

```
Leader sends: prev = 3@term1, entries = [4@term2]

Follower A: [1@1][2@1][3@1]          has 3@1      → accept, now [1@1][2@1][3@1][4@2]
Follower B: [1@1][2@1]               no entry 3   → reject
Follower C: [1@1][2@1][3@5]          3 is term 5  → reject
```

This one check is what keeps logs identical. By induction: if the
follower agrees with the leader at entry 3, and entry 3 was only accepted
because they agreed at entry 2, and so on, then **the whole log up to 3
matches**. That's the **Log Matching** property: two logs with the same
entry (same index and term) are identical up to it.

When an accepted message brings an entry that differs from what the
follower already has at that index (rule 3), the follower **deletes its
entry and everything after it**, then appends the leader's (rule 4).
Followers never delete an entry that matches, so a late, duplicated message
can't erase newer entries.

A follower **saves the entries to disk before it replies "success"**. Its
reply counts toward a majority, so it must never claim to have an entry it
could lose in a crash.

### nextIndex and matchIndex

For each follower, the leader keeps two numbers:

| | Meaning | Starts at | Moves |
|---|---|---|---|
| `nextIndex` | the next entry to send this follower | leader's last index + 1 (optimistic) | back on rejection, forward on success |
| `matchIndex` | the highest entry known to be on this follower | 0 (pessimistic) | only forward, on success |

A new leader starts by assuming every follower is up to date. If one
isn't, the consistency check fails, and the leader moves that follower's
`nextIndex` back and tries again, until they meet at a point where the logs
agree. From there, the follower's extra entries are deleted and the leader's
are copied over.

### Fast backup

Moving back one entry per round trip is slow when a follower has many
wrong entries. So a rejecting follower adds a **hint**:

- "My log is too short: start at my last index + 1", or
- "My entry at `prevLogIndex` is from term **T**, and my term-T entries
  start at index **I**."

The leader then jumps: if it also has entries from term T, it continues
right after its last term-T entry. Otherwise it jumps straight to I. Either
way it skips a whole term per round trip:

```
Follower: [1@1][2@2][3@2] … [51@2]     (50 entries from term 2)
Leader:   [1@1][2@3][3@3] … [51@3]     (50 entries from term 3)

One entry per round trip:   50 rejections
With the hint:              "my entry 51 is term 2; term 2 starts at 2"
                            → the leader has no term 2 → jump to 2
                            → done after 1 rejection
```

`TestFastBackupSkipsWholeTerms` checks exactly this case: at most 2
rejections instead of 50.

### When is an entry committed?

The leader updates `commitIndex` when a **majority** stores an entry,
including the leader itself. Once committed, an entry is safe forever:
any future leader needs votes from a majority, and at least one voter in
that majority has the entry. The voting rule from section 3 ("only vote for
a log at least as up to date as yours") then stops anyone missing it from
winning.

Followers learn the commit index from the `leaderCommit` field in each
AppendEntries. Then every node applies the newly committed entries, in
order. In the code this happens through `Ready`: save, send, then apply
`CommittedEntries`, then `Advance()`.

### Figure 8: the subtle rule

There is one catch. **A leader may only count replicas for entries from
its own current term.** Older entries become committed *indirectly*, when
a later entry from the current term is committed.

Why? Here's Figure 8 of the paper, which `raft/figure8_test.go` replays
step by step with five real nodes:

```
(a) S1 leads, writes entry 2 ("A"), copies it to S2 only.
(b) S1 crashes. S5 becomes leader (votes from S3, S4) and writes its own
    entry 2 (newer term), then crashes before sending it.
(c) S1 comes back, becomes leader again and copies "A" to S3.
    "A" is now on S1, S2, S3: a MAJORITY. Is it committed?
(d) If S1 crashes now, S5 can still win: its entry 2 has a newer term than
    the last entries of S3 and S4, so they vote for it. S5 then overwrites
    "A" on everyone.
```

So in (c), "A" sat on a majority and **still got erased**. If S1 had
called it committed and applied it, S1 would have applied "A" at index 2
while everyone else applied S5's entry there. The state machines would
disagree forever. The test checks that in (c) S1's commit index stays at
1. It also checks the other branch: once S1's *own-term* entry reaches a
majority, "A" is committed along with it, and S5 can never win again.

### The no-op entry

If entries from older terms can only be committed together with a
current-term entry, a new leader with no client writes could leave them
uncommitted for a long time. So every new leader immediately appends an
empty **no-op** entry from its own term (section 8 of the paper). The
no-op gets committed in the first round trip, and everything before it
gets committed with it.

Here is all of it in a real run
(`go run ./cmd/quorum-sim -seed 16 -writes 20 -drop 0 -crash-leader-every 30 -min-downtime 3 -max-downtime 15 -max-entries-per-msg 1 -ticks 200`):

```
tick 60  n3 crashes (down for 12 ticks)          ← leader of term 2; its entry 8
                                                   (a client write) never left it
tick 72  n3 restarts from its saved state (term 2, voted for n3, 8 log entries, 6 committed)
tick 76  n3 refuses to vote for n5 in term 3: its log (last entry 8, term 2)
         is more up to date than n5's (last entry 7, term 2)
tick 78  n5 wins term 3 with votes from n2, n4 and n5 and becomes LEADER
tick 78  n5 adds a no-op as entry 8 (term 3), so it has an entry from its own term to commit
tick 80  n3 deletes its entry 8 (from term 2): it conflicts with leader n5's log
tick 81  n5 COMMITS entries 7-8: k8=5 and a no-op. n1, n2, n3, n4 and n5 have them, ...
```

Look at the last three lines:

- n3's entry 8 was **never committed**, so deleting it is fine. That
  client never got a "done", and would retry.
- Entry 7 (`k8=5`) is from the **old** term 2. n5 doesn't commit it by
  counting copies. It commits it **together with its own no-op** from term
  3. That's the Figure 8 rule at work.

### The four safety properties

The simulator now referees everything Raft promises (Figure 3 of the
paper), on every step of every run:

| Property | Promise | How the simulator checks |
|---|---|---|
| Election Safety | at most one leader per term | records every winner per term |
| Log Matching | same index + term ⇒ identical logs up to there | keeps a running hash of each saved log; the same (index, term) must always have the same hash |
| Leader Completeness | a committed entry is in every later leader's log | on every election, compares the winner's log with everything committed in earlier terms |
| State Machine Safety | no two nodes apply different commands at one index | on every apply, compares with what other nodes applied there |

### How it's tested

- **Unit tests** for every AppendEntries receiver rule, the hints, fast
  backup, commit-by-majority, catch-up after a crash, and re-applying
  committed entries after a restart.
- **Figure 8** step by step, both branches.
- **Safety under chaos**, as two profiles × 1,000 seeds, each property its
  own subtest:
  - *chaos* (20% message loss, random crashes, writes): 41,165 client
    writes, 32,490 entries committed, 7,069 conflicting entries deleted.
  - *leader-churn* (the leader crashes every 15 ticks, one entry per
    message, no loss): 51,716 writes and 38,964 conflicting entries deleted.
    This profile exists to hunt for Figure 8 situations (see below).
  - Zero violations in both.
- **Progress:** after 300 ticks of chaos, stop it, and all five nodes must
  end with identical logs, fully committed and applied. Over 5,000 seeds:
  half within 36 ticks, the slowest 129. The test allows 300.
- **Catch-up:** a follower is down while 200 entries are written; after
  restart it gets and applies all of them (13 ticks at worst, with up to 64
  entries per message).

### Planted bugs

**(a) Commit older-term entries by counting copies** (deleting the
`log[N].term == currentTerm` check):

- The Figure 8 test failed immediately: `(c) S1 committed up to 2`.
- The general *chaos* profile did **not** catch it in 1,000 seeds. The
  dangerous situation needs a very particular sequence of leaders.
- That's why the *leader-churn* profile exists. It caught the bug in 59
  of 1,000 seeds, as Leader Completeness violations ("n2 became leader of
  term 16 without entry 8, which n3 committed in term 15"). In 17 seeds it
  also broke State Machine Safety: a node applied `k9=3` at index 4, and
  after a restart, a no-op at that same index.

Lesson: random testing finds a lot, but some bugs need a scenario built to
provoke them. That's why we have both.

**(b) Skip the prevLog consistency check:**

- The subtle form (check only that an entry *exists* at `prevLogIndex`,
  ignore its term) failed the receiver-rule unit test, both Figure 8
  tests, and the fast-backup test. In the simulator, Log Matching broke
  in 318 (chaos) and 921 (leader-churn) of 1,000 seeds.
- The blunt form (no check at all) put entries at the wrong positions. At
  first that made the program crash with "slice bounds out of range".
  That's still a test failure, but it explains nothing. So we taught the
  simulator to report a gap in a saved log as a violation. Now it says
  "n2 was asked to save entry 8, but its log ends at 6", in 999 and
  1,000 of 1,000 seeds.

Both bugs were removed after the experiment.

### Try it

```bash
go run ./cmd/quorum-sim -seed 42 -writes 20
make sim SEED=16 WRITES=20
go test -v -run 'Figure8' ./raft
go test -v -run 'SafetyUnderChaos|Converges|CatchesUp' ./sim
```

---

## 5. A real five-node cluster

### What we built

Until now, Raft only ran inside the simulator. Now each node is a real
program, `quorum-server`, and five of them make a cluster:

```
        client (quorum-cli, curl, the Go client library)
              │  HTTP: PUT/GET/DELETE/POST /kv/{key}
              ▼
 ┌──────────── one quorum-server process ─────────────┐
 │  HTTP API ──► loop goroutine ──► raft.Node (pure)   │
 │                  │    ▲                             │
 │     save+fsync ◄─┤    ├── messages from other nodes │
 │   storage (WAL)  │    │                             │
 │                  ├────┴─► transport (gRPC) ─────────┼──► other nodes
 │                  └─► apply to kv store              │
 └─────────────────────────────────────────────────────┘
```

- `storage/raftstore.go` saves Raft's log entries and HardState in the WAL
  from section 2.
- `transport/` carries Raft messages between nodes over **gRPC**.
- `server/` runs each node's **loop** and the HTTP API.
- `kv/` gained **client sessions**, so retried requests are applied
  exactly once.
- `client/` and `quorum-cli` find the leader and retry for you.
- `scripts/cluster.sh` and `deploy/docker-compose.yml` start five nodes.

### The server loop

`raft.Node` is pure: it never runs on its own. A single goroutine per node
drives it:

```go
for {
    select {
    case <-ticker.C:        node.Tick()      // every 10 ms
    case m := <-fromPeers:  node.Step(m)     // gRPC delivered a message
    case p := <-proposals:  node.Propose(p)  // a client request
    }
    // also handle any other events already waiting (one fsync covers them all)
    rd := node.Ready()
    save(rd.HardState, rd.Entries)   // 1. write to disk + fsync
    send(rd.Messages)                // 2. only now talk to other nodes
    apply(rd.CommittedEntries)       // 3. update the key-value store, answer clients
    node.Advance()                   // 4. done
}
```

Only this goroutine touches the Raft node, so Raft needs no locks.
Everything else (HTTP handlers, gRPC) talks to the loop through channels.

With 10 ms ticks, a leader sends heartbeats every 30 ms (3 ticks), and a
follower waits 150–300 ms (15–30 ticks) before starting an election.

### Why save BEFORE sending

The rule from `CLAUDE.md`: *always save HardState and log entries to disk
before sending messages.* Here's what goes wrong otherwise. Say node n2
sends "I vote for n1 in term 5", then crashes before the vote reaches disk:

```
n2: votes for n1 (sent!) ── crash ── restart: "term 5? I never voted."
n2: votes for n3 in term 5  ← two votes in one term: n1 AND n3 can both win
```

The same goes for acknowledging entries: if a follower says "I have entry 7"
and then forgets it, the leader may count entry 7 as committed while it
really is on fewer than a majority of disks.

**How we test it.** `server/order_test.go` wraps every node's "save" and
"send" steps. Each time a message leaves a node, the test checks that
whatever the message promises is already on disk: the term it carries, a
vote it grants, entries it acknowledges or ships. In one run it checked
124 acknowledgments, 124 shipments of entries and every vote. Nothing was
sent before it was saved.

**The planted bug.** We swapped two lines so the node sends *before*
saving. The ordering test failed instantly, and it named the exact
problem:

```
n2 sent RequestVoteResponse n2->n1 term=1 granted=true before saving: ...
n2 sent AppendEntriesResponse n2->n1 success=true index=1 before saving:
   it acknowledges entry 1, but only 0 entries are saved
```

But **all the SIGKILL tests still passed**, 3 runs out of 3. Why? `kill -9`
kills the program, not the computer. Data handed to the operating system
with `write()` still reaches the disk. The bug only bites if the crash
lands in the few microseconds between "send" and "write", which almost
never happens. A **power cut** is different: it also loses whatever was
written but not yet fsynced, a window of milliseconds on every single
request. So the bug can only be caught by:

1. checking the *order* directly (our ordering test), or
2. real power-cut testing (pulling the plug, or tools that simulate it).

This is a big lesson in testing: some bugs are invisible to the obvious
test. You need a test that checks the rule itself.

### Deleting entries from an append-only log

Sometimes a follower must delete entries that conflict with the new
leader's log (section 4). But the WAL can only append! The trick: when
entry 7 is saved again with different contents, replay treats it as "the log
is now entries 1–6 plus this new entry 7; forget the old 7 and anything
after it."

```
WAL records:  E1 E2 E3 E4 H   E3' H   E4' H
replay:       [1 2 3 4]    → [1 2 3'] → [1 2 3' 4']
```

`E` is an entry record and `H` a HardState record. Within one save, entries
are written before the HardState, with a single fsync. If a crash cuts a
save in half, recovery keeps the first part, so a commit index never points
at entries that aren't on disk.

### gRPC between nodes

`proto/raft.proto` describes the messages, field by field the same as
`raft/types.go`. `make proto` generates Go code from it. A test fills every
field of a `raft.Message`, sends it through protobuf and back, and fails if
anything got lost. So adding a field to one file but not the other is
caught.

Raft messages are one-way: a vote is answered by a *separate* message
later. So there's one RPC, `Send(Batch)`, carrying a batch of messages for
one node. The transport is built so that **one slow node can't slow down the
others**:

- each peer has its own queue and its own sending goroutine,
- `Send` never waits: if a peer's queue is full, the message is dropped
  (Raft resends what matters with the next heartbeat),
- every call has a 1-second timeout,
- after a failure, the queued messages are thrown away (they're stale),
  and the next try waits a little, backing off up to a cap.

A test points one "peer" at a server that accepts connections but never
answers. Messages to the healthy peer still arrive promptly.

**A bug we found by running it.** At first the back-off cap was 1 second.
When we killed the leader and later restarted it, the cluster's term jumped
from 2 to 4 or 5. Here's what happened. The new leader was retrying the dead
node only once a second. When the node came back, it didn't hear a heartbeat
within its 150–300 ms election timeout. So it started an election it couldn't
win (its log was behind), but its higher term made the real leader step
down. The fix: cap the retry delay at half the shortest election timeout
(75 ms). Now a returning node always hears from the leader first, and the
term stays put. A Raft extension called **PreVote** fixes this for good. We
may add it later.

### Client requests go through the log

Every request, including reads, becomes a log entry:

1. The leader appends the command and remembers "client X is waiting for
   entry 42".
2. When entry 42 is committed and applied, the result goes back to client X.
3. If the leader loses its leadership first, it can't know what happens to
   entry 42 (a new leader may keep it or overwrite it). So it tells the
   client "leadership changed, retry".

Reading through the log is slow (a read costs a write and an fsync), but
it's simple and **linearizable**: a read sees every write that finished
before it started. Prompt 7 adds a faster way (ReadIndex).

### Redirects

Only the leader can add to the log. When a follower gets a request, it
answers with a redirect:

```
HTTP/1.1 307 Temporary Redirect
Location: http://127.0.0.1:8084/kv/color
Quorum-Leader: 4
```

With `curl -L`, curl follows the redirect automatically. If no leader is
known (an election is going on), the answer is `503` with `Retry-After: 1`.

### Exactly-once: client IDs and sequence numbers

Retries are dangerous. Picture this:

```
client:  APPEND log "+1" ──► leader applies it ──► reply lost in the network
client:  (timeout) retry APPEND log "+1" ──► applied AGAIN → "+1+1"  ✗
```

The fix (from the Raft dissertation, §6.3): every client picks a random
**client ID** and numbers its requests 1, 2, 3, … A retry reuses the same
number. The key-value store keeps a **session table**:

```
client 7  →  last request: 12, result: OK
```

When request 12 from client 7 shows up again, the store skips it and
returns the saved result (the response says `Quorum-Duplicate: true`).
Because the table changes only through log entries, every node has the
same table, and a restarted node rebuilds it by replaying its log.

A client must send one request at a time, which is why `client.Client`
serializes its calls. We added **APPEND** for testing, because applying an
APPEND twice is visible, while applying a PUT twice isn't. One test puts a
"lossy proxy" in front of the leader that throws away the first reply. The
client retries, and the value contains the token once.

### Running it

```bash
scripts/cluster.sh start        # 5 nodes on ports 8081-8085
bin/quorum-cli put color blue
bin/quorum-cli status
scripts/cluster.sh kill-leader  # SIGKILL
bin/quorum-cli status           # a new leader, a higher term
```

A real run:

```
NODE  ROLE      TERM  LEADER  COMMIT  APPLIED  LOG  KEYS  URL
n1    follower  2     n3      12      12       12   7     http://127.0.0.1:8081
n2    follower  2     n3      12      12       12   7     http://127.0.0.1:8082
n3    LEADER    2     n3      12      12       12   7     http://127.0.0.1:8083
?     DOWN      -     -       -       -        -    -     http://127.0.0.1:8084
n5    follower  2     n3      12      12       12   7     http://127.0.0.1:8085
```

n4 was the leader of term 1 until it was killed. The next write went
through 325 ms after it started, election included: n3 had won term 2. Every
value written before the crash was still there.

Or with Docker: `docker compose -f deploy/docker-compose.yml up --build -d`.

### How it's tested

- **In-process clusters** (`server/`, `client/`, `cmd/quorum-cli`): real
  nodes with real gRPC and real fsyncs, inside one test. They cover
  replication, redirects, no leader without a majority, exactly-once,
  failover, restarting every node, a failing disk stopping the node, and
  the ordering check.
- **Real processes** (`cmd/quorum-server/cluster_test.go`): five
  `quorum-server` programs on localhost.
  - Writes reach every node.
  - **The leader is SIGKILLed while 4 clients append.** In one run, 124
    appends were acknowledged (40 before the kill). Every one was present
    exactly once, and each client's appends were in order.
  - A node killed while 100 writes happen catches up after restart.
  - With 3 of 5 nodes down, writes fail. Bring one back and they work again.

### What's next

The log grows forever, and a restarted node replays all of it. Snapshots
(prompt 6) fix that. Reads cost a full log write, which ReadIndex (prompt
7) fixes.

---

## 5.1 Running in Docker, and a bug only Docker could show

### What we did

We built the image (39 MB: `quorum-server` and `quorum-cli` on Alpine), ran
the five-node cluster with `docker compose`, and repeated the demo there:

- writes through `quorum-cli`, and through a follower with `curl -L`: the
  follower answered `307` with `Location: http://localhost:8081/...`, the
  leader's address as seen from your Mac,
- `docker compose kill` on the leader's container (exit code 137, a real
  SIGKILL): the next write went through 91 ms later under a new leader,
  with every old value intact,
- `docker compose start` on it: it came back from its volume and caught up,
- `docker compose down` then `up`: new containers, same volumes, all data
  still there.

### The bug

After one `down`/`up`, the cluster went through **three** elections instead
of one. The logs showed why:

```
05.741  node3 starts (the last container to come up)
05.805  n5 (the new leader) → node3: "name resolver error: produced zero addresses"
06.364  n4 becomes leader of term 5
```

n5 tried to reach `node3` a moment before Docker's DNS knew that name.
gRPC's own DNS resolver then waits about a second before looking the name
up again. That's far longer than the 150–300 ms election timeout. So node3
heard no heartbeat, started elections it couldn't win, and its higher
terms forced the real leader to step down. (The same resolver re-resolves
a name at most every 30 seconds, so a container that came back with a new
IP could have stayed unreachable even longer.) On a laptop the peers are
IP addresses and are never looked up, which is why the local tests never
saw this.

**The fix** is one word: `passthrough:///node3:9000` tells gRPC to hand the
address straight to the network dialer, which looks the name up again on
every connection attempt, on our own fast retry schedule.

**Measuring it.** A race like this doesn't happen on every run (four plain
restarts with the old image were all fine). So we created the situation on
purpose: start four nodes, let them elect a leader, start the fifth one
second later, and repeat four times:

| | DNS errors | 5th node following the leader after | extra elections |
|---|---|---|---|
| before | in all 4 runs | 480–776 ms | 2, in 1 run of 4 |
| after | none | 286–401 ms | none |

### Better logs

The logs had also been too quiet to explain the problem. Now each node says
when it **starts an election**, once per run of failed elections, so a cut-off
node doesn't flood its log. It also says **whom it follows** whenever that
changes. `docker compose -f deploy/docker-compose.yml logs -f` now tells the
whole story of a leader crash:

```
node3  heard from no leader in time; starting an election  term=24
node4  heard from no leader in time; starting an election  term=24
node4  became leader  term=24
node1  following  leader=n4 term=24
node2  raft node started  term=23 log_entries=74      ← the killed node is back
node4  peer reachable again  peer=n2
node2  following  leader=n4 term=24
```

Here two nodes timed out in the same millisecond. n4's votes arrived first,
and 3 ms later the cluster had its new leader.

### Lesson

Run the real thing in the real environment. The unit tests, the simulator
and the local process tests all passed. This bug lived in the gap between
"addresses are IPs" and "addresses are container names".

---

## 6. Correctness testing: chaos, linearizability and planted bugs

### What we built

- **Harsher chaos in the simulator:** network partitions that heal after a
  while, crashes in the middle of client writes, and **power cuts** that
  lose whatever a node hadn't finished saving.
- **The real key-value layer inside the simulator.** The KV-on-Raft logic
  moved out of `server/` into a new pure package, `replica/`, so the server
  and the simulator now run the *same* code. Simulated clients send PUT,
  GET, APPEND and DELETE with client IDs and sequence numbers, and resend
  when they hear nothing, just like the real client library.
- **A history recorder:** every operation, written down the way its client
  saw it.
- **`checker/`:** a Porcupine model of the key-value store. The history of
  every simulated run is checked for linearizability.
- **Five planted bugs**, each switched on by a test-only flag, and a test
  that proves the suite catches every one of them.
- **CI:** 1,000 seeds per profile on every push, and 100,000 every week.
- **`go run ./cmd/quorum-sim -seed N -check`:** checks one seed and says
  PASS or FAIL in plain English.

### Deterministic simulation testing

Section 3 built the simulator. This section turns it into a way of testing,
called **deterministic simulation testing**. The idea in one sentence: run
the real code in a fake world that you control completely, and let a random
number generator decide what goes wrong.

The fake world is everything around the Raft and key-value logic: the
network, the disks, the clock and the clients. The simulator owns all of
them, and every random choice comes from one generator started from a
**seed**. So a whole run is decided by its seed:

```
seed 14 → the same lost messages, the same crashes, the same partitions,
          the same client requests and the same answers. Every time.
```

That gives us three things that tests on real machines can't:

1. **Speed.** A simulated tick takes microseconds; a real one lasts 10 ms.
   The 3,000 runs CI does on every push take a few seconds. At real speed
   they would take over four hours, and someone would have to cause every
   crash and partition on cue.
2. **Replay.** A failing run prints its seed. Running the seed again runs
   the failure again, exactly, as often as you like, with every event
   printed.
3. **Rare events, often.** A power cut in the instant between saving and
   sending, or a partition that heals just as a new leader wins, almost
   never happens on real machines. In 100,000 seeds it happens thousands of
   times.

This is also why `raft/` and `replica/` must stay pure. Code that reads the
real clock or opens a real socket can't be put into a fake world.

### The new faults

| Fault | What happens | What it hunts for |
|---|---|---|
| Two groups | e.g. {n1, n4} and {n2, n3, n5} can't reach each other | a leader in the small group that keeps accepting work |
| Leader cut off | the leader can't reach any other node, but clients can still reach it | an old leader that still answers clients |
| One-way links | messages n1→n3 are lost, but n3→n1 still arrive | code that assumes "if I hear you, you hear me" |
| Crash during a client write | a node crashes right after taking a request into its log: before saving it, or after saving and sending it but before it commits | lost writes, or writes applied twice |
| Power cut | a crash *in the middle of* saving: that save never reaches the disk | anything sent before it was saved |

Partitions heal by themselves after a random time (20 to 80 ticks in the
check profile), and later a new one may start.

**Power cuts.** An ordinary simulated crash happens between steps, when
everything a node did is already on its disk. A real machine can lose power
at any instant, including the moment between "I decided to vote" and "my
vote is on disk". So now the simulated disk can fail a save with a power
cut: nothing of that save is written, and the node is dead. When it
restarts, it has only what was saved before.

With the right order (save, then send) a power cut does no harm. The
messages of that `Ready` were never sent, so nobody heard a promise that
isn't on disk. With planted bug (d) the messages go out *first*. This is
what happened on seed 5 of the chaos profile:

```
tick  382  n2 votes for n4 in term 19
tick  382  POWER CUT at n2 while it was saving: whatever it had not finished saving is lost
tick  407  n2 restarts from its saved state (term 18, voted for n2, 16 log entries, 15 committed)
tick  408  SAFETY VIOLATION (Election Safety): n2 voted for both n4 and n1 in term 19
```

n4 got n2's vote, but the vote never reached n2's disk. After the restart
n2 thought it hadn't voted in term 19, so it voted again, for n1. Now two
candidates hold n2's vote in the same term, and two leaders become
possible. Before power cuts, the simulator couldn't see this bug at all:
an ordinary crash never fell between a send and its save.

### Clients in the simulator

In the check profile, five clients share three keys (`k0`, `k1` and `k2`),
so they collide all the time. Each client runs one operation at a time:
30% PUT, 30% APPEND, 30% GET and 10% DELETE. Every value written is unique: client 3's 17th request
writes `3.17;`. So when a GET returns `"1.10;3.17;"`, we know exactly which
writes it saw, and in which order.

Like the real client library, a simulated client:

- sends to the node it thinks is the leader, or else to the next node in
  turn;
- follows "I'm not the leader, ask n4" redirects;
- resends the **same** request (same client ID, same sequence number) when
  it hears nothing for 15 ticks. The duplicate filter from section 5 makes
  sure a write is applied once, however many times it's sent;
- gives up after 200 ticks. The outcome is then **unknown**: the write may
  have happened, or not. (An operation still waiting when the run ends is
  unknown too.)

The clients talk to `replica.Replica`, the same code the real server runs.
`replica/` takes requests in, puts them through the Raft log and hands the
answers out. `server/` only adds gRPC, HTTP and the real disk around it.

### The history

The recorder writes down each operation the way the **client** saw it.
Two real lines from seed 14:

```
client  operation          answer    sent at  answered at
c3      put(k1, "3.11;")   ok        237      273
c5      get(k1)            "3.10;"   281      302
```

Times are simulated ticks. (Each time is stored as tick × 1000 plus a
counter, so two things that happen in the same tick keep their order.) An
operation whose client gave up is written down with no answer and marked
**unknown outcome**.

The recorder never looks inside the cluster. That's the point:
linearizability is a promise about what *clients* see.

### Linearizability, with a simple example

A key-value store is **linearizable** if it behaves as if there were only
**one copy** of the data, and each operation took effect **at a single
instant** somewhere between its request and its answer.

In practice: once a write has been acknowledged, every read that *starts*
after that must see it, or something newer.

Here is an example with one key `x`, missing at first. Time goes to the
right, and each bar runs from request to answer:

```
time →           1   2   3   4   5   6   7   8   9
A: put(x, "1")   [-------]                          → ok
B: get(x)                    [-------]              → "1"
C: get(x)                                [-------]  → missing
```

Can one copy explain this? A's put takes effect somewhere between 1 and 3.
B starts later and reads "1": fine. C starts after B has *finished*
reading "1", and nobody deleted `x`, yet C reads "missing". One copy can't
go from "1" back to missing on its own. **Not linearizable.** This is what
a stale read looks like: C asked an old leader that never heard of the put.

Now let A's put take longer:

```
time →           1   2   3   4   5   6   7   8   9
A: put(x, "1")   [-------------------------------]  → ok
C: get(x)            [-------]                      → missing
B: get(x)                        [-------]          → "1"
```

Order them C, then A's put, then B, and one copy explains everything:
**linearizable**. Operations that overlap in time may be put in either
order. Operations that don't overlap must keep their real order. (Notice
that B saw the put before A got its "ok". A write can take effect before
its answer arrives.)

An operation with an **unknown** outcome may have taken effect at any
instant after its request, or never. The checker may pick whichever
explains the history.

### What Porcupine does

[Porcupine](https://github.com/anishathalye/porcupine) is a Go library that
answers one question: **is there an order of these operations that a
single copy could have produced?** It finds out by searching:

1. Pick an operation that could go first: one that was sent before every
   other remaining operation got its answer.
2. Run it on a **model**, a tiny single-copy version of the system, and
   compare the model's answer with the answer the client really got.
3. If they match, carry on with the remaining operations. If nothing can
   go next, undo the last choice and try another one (backtracking).
4. If some order explains every operation, the history is linearizable.
   If every order gets stuck, it is not, and that's a proof.

Our model, `checker.Model`, is about 30 lines. Its state is one key's value
(or "missing"), and `Step` says what each operation must answer and what
the value becomes:

```
get:     the answer must be the current value (or "missing")
put:     the value becomes the new value
append:  the value becomes the old value + the new value
delete:  the key becomes missing
```

(PUT, APPEND and DELETE also answer whether the key existed before, and
the model checks that too.)

In general this search can explode (the problem is NP-complete), but two
things keep it fast:

- **One key at a time.** Keys never affect each other, so the model's
  `Partition` function splits the history by key, and each small piece is
  searched on its own.
- **Remembering dead ends.** Porcupine caches the combinations of
  "these operations done, this state" it has already tried.

A history of 2,000 operations is checked in a few milliseconds.

When a history is **not** linearizable, Porcupine can draw it as a web
page: one row per client, one bar per operation from request to answer,
and for each broken key the longest order that works plus the operation
that can't be fitted in. `quorum-sim -check` and the tests save that page.

### Bug (e): a stale read only Porcupine can see

With planted bug (e), a leader answers GET from its own memory instead of
putting the GET through the log. That's faster, and it's wrong. Seed 14
shows why:

```
tick  239  NETWORK PARTITION: n2 (the leader) is cut off from every other node, though clients can still reach it (for 64 ticks)
tick  259  n4 wins term 13 with votes from n3, n4 and n5 and becomes LEADER
tick  273  client c3 gets its answer: put(k1, "3.11;") → ok, after 36 ticks
tick  296  client c5 heard nothing about request #10 for 15 ticks and sends it again, to n2
tick  302  client c5 gets its answer: get(k1) → "3.10;", after 21 ticks
```

n2 is cut off, so it never hears about term 13, and it still believes it is
the leader. c5's GET reaches it, and n2 answers from memory: `"3.10;"`. But
`"3.11;"` replaced that value at tick 273, before c5 even asked. That's
row C of the first example.

Raft's four safety properties all **pass** on this run. Every log is fine,
and every node applies the same commands in the same order. Only what the
clients saw is wrong, so only the linearizability check catches it:

```
Safety (Raft's guarantees, checked during the run): PASS
Linearizability (Porcupine): FAIL
  The clients saw answers that no single copy of the data could have given, on key k1
```

With the correct code, n2 puts the GET into its log. It can never commit
it without a majority, so c5 never gets an answer from n2; after a retry
it gets the right one from n4.

### Planted bugs

How do you know a test can catch bugs? Put one in on purpose and check that
the test fails. Each planted bug is a one-line change behind a switch: a
`bugs.Set` field in the config, which only tests and `quorum-sim -bugs`
ever set. The real server never turns one on.

`TestPlantedBugsAreCaught` is a table test with one row per bug. It runs
the whole suite (all three profiles) seed after seed until something
fails, and a bug that survives 300 seeds fails the test. The same suite
with no bug planted must pass all 1,000 seeds of every profile.

Failing seeds out of 1,000 per profile:

| Bug | The planted mistake | Caught mostly by | chaos | leader-churn | check |
|---|---|---|---|---|---|
| (a) commit-old-term | commit an older term's entry by counting copies (Figure 8) | Leader Completeness | 0 | 37 | 1 |
| (b) skip-prevlog-check | accept AppendEntries without checking `prevLogTerm` | Log Matching | 197 | 844 | 418 |
| (c) double-vote | a follower may vote twice in one term | Election Safety | 1,000 | 1,000 | 996 |
| (d) send-before-persist | send a `Ready`'s messages before saving it | Election Safety, Leader Completeness | 16 | 9 | 17 |
| (e) stale-read | answer GET from the leader's memory | Linearizability | 1 | 0 | 46 |
| no bug | | | 0 | 0 | 0 |

What the table shows:

- **Every bug is caught**, and correct code passes every seed.
- **Each check earns its place.** The bugs are caught by different checks.
  Bug (e) breaks none of Raft's four properties, so without Porcupine
  nothing would notice it.
- **Bug (d) needs power cuts.** A node sends a vote or an acknowledgement,
  and then a power cut stops it from saving what it promised. A lost vote
  can be given twice (Election Safety). A lost entry may already have been
  counted by the leader, which then commits an entry that isn't really on
  a majority, and a later leader doesn't have it (Leader Completeness).
- **Profiles matter.** Plain chaos never caught bug (a). The check profile
  is the only one that really catches bug (e), because it keeps five
  clients busy reading through partitions.
- **The numbers measure the tests themselves.** With realistic clients
  (one request at a time, each waiting for its answer), leader-churn
  caught bug (a) in only 8 of 1,000 seeds, down from 59 in section 4: far
  fewer entries were waiting in the logs when leaders crashed. Eight busy
  clients that resend after 10 ticks brought it up to 37. Without the
  planted bug, nobody would have noticed that the test had become weaker.

### Results

**1,000 seeds per profile**, what CI runs on every push:

| Profile | What it stresses | Elections | Crashes (power cuts) | Partitions | Conflicting entries deleted | Operations checked by Porcupine | Violations |
|---|---|---|---|---|---|---|---|
| chaos | everything at once; 20% of messages lost | 65,085 | 21,950 (2,082) | 4,774 | 936 | 8,373 | 0 |
| leader-churn | the leader crashes every 15 ticks | 49,810 | 29,654 (2,510) | 0 | 20,149 | 12,514 | 0 |
| check | five clients reading and writing through partitions | 40,756 | 11,338 (4,573) | 7,406 | 13,649 | 106,290 | 0 |

**100,000 seeds per profile**, what the weekly job runs. We ran it once on
a 10-core laptop, and it took about nine minutes:

| Profile | Elections | Crashes (power cuts) | Partitions | Operations checked by Porcupine | Violations |
|---|---|---|---|---|---|
| chaos | 6,457,778 | 2,214,099 (209,656) | 471,621 | 850,711 | 0 |
| leader-churn | 4,998,427 | 2,965,373 (256,836) | 0 | 1,242,864 | 0 |
| check | 4,103,566 | 1,136,207 (455,562) | 740,447 | 10,593,827 | 0 |

That's 300,000 runs: more than 15 million elections, 6 million crashes and
12 million client operations checked, with zero violations. Porcupine never
gave up on a history; every check ended with a clear answer.

### CI

- **Every push:** `go test -race ./...` with `QUORUM_SIM_SEEDS=1000`: 1,000
  seeds of each profile and the planted-bug test, all under the race
  detector. The job may take at most 10 minutes. On GitHub's machines it
  takes about two, and the simulator's part (3,000 runs plus the planted
  bugs) under one.
- **Every Monday:** `.github/workflows/sim-weekly.yml` runs 100,000 seeds
  of each profile, without the race detector (it makes everything several
  times slower). It can also be started by hand from the Actions tab
  ("Run workflow"), with any number of seeds.
- **When something fails,** the failure folder is uploaded as an artifact.
  `failing-seeds.txt` lists every failing seed with the command that
  replays it. The first 20 failing runs per property are saved with their
  event log and, for linearizability failures, Porcupine's web page.

GitHub pauses scheduled workflows in a public repository after 60 days
without any activity. The "Run workflow" button works either way.

**The first CI run failed**, and not in the simulator. A transport test
from section 5 checked "is n2 reachable?" the moment n2 had received a
message. But the sender only marks n2 reachable when its call returns, a
moment *after* n2 has the message. On a laptop that moment was always
over by the time the test looked; on GitHub's slower machine it wasn't.
The test now waits (up to 5 seconds) for the stats to catch up. Real
machines have timing races that a deterministic simulator, by design,
never shows. That's one more reason to have both kinds of tests.

### What a pass does and doesn't tell you

The checkers find bugs. They **can't prove there are none**. A pass means
"we looked hard and found nothing", and nothing more:

- 100,000 seeds is a tiny sample of all the ways messages, crashes and
  requests can interleave. Bug (a) needed a profile built for it (see
  section 4): plain chaos missed it.
- The simulator only has the faults we thought of. Real disks can tear a
  write in half, real networks can deliver a message twice, and real
  clocks drift. None of that is simulated yet, and neither is the real
  disk code or gRPC.
- A check is only as good as its rules. A wrong model, or a hole in a
  safety check, passes things it shouldn't.
- Planted bugs show that the checkers see the bugs *we thought of*. They
  say nothing about the bugs we didn't think of.

So a green run is evidence, not proof. As Edsger Dijkstra pointed out long
ago, testing can show that bugs are there, but never that they aren't.

### Try it

```bash
go run ./cmd/quorum-sim -seed 7 -check
go run ./cmd/quorum-sim -seed 14 -check -bugs stale-read
go run ./cmd/quorum-sim -profile chaos -seed 5 -check -events -bugs send-before-persist
go test -v -run PlantedBugs ./sim
make sim-seeds SEEDS=10000
```

The second command fails on purpose: Porcupine catches the stale read and
saves its web page of the history. The path is printed; open it in a
browser and hover over the bars.

---

## 6.1 Maintenance after two weeks away

### What we did

Nothing in Quorum changed for two weeks, and every test still passed. But
the world around it moved. A health check found four things to fix, and none
of them was a bug in our code:

1. a Go security release we weren't using;
2. security fixes in a library we don't even import ourselves;
3. GitHub Actions warnings;
4. a weekly test that had quietly stopped testing anything new.

### Go patch releases

Go puts out a small "patch" release (1.27.4 → 1.27.5) every month or so.
Patch releases never change the language. They fix bugs, and often
security problems. Go 1.27.5 fixed six advisories, for example a request
that could make `net/http` use far too much memory or CPU.

Our `go.mod` says `go 1.27.4`. That line is a minimum, and it also tells
CI which Go to install (`setup-go` reads it). So CI kept using 1.27.4
until we changed one line:

```
go 1.27.5
```

With `GOTOOLCHAIN=auto` (the default), running any `go` command in the
repo then fetches Go 1.27.5 from Go's own download servers if your machine
has an older one.

**How risky was it?** We checked what Quorum actually uses. It doesn't
parse forms or file uploads and doesn't go through proxies, and it only
reads JSON from its own servers. So the risk was low. Still, updating is
cheap, and it's much easier than working out the risk every time.

### Indirect dependencies

`go.mod` lists modules we don't import ourselves, marked `// indirect`.
For example, gRPC needs `golang.org/x/net` (for HTTP/2). That code is
compiled into our binaries just like ours, so its bugs are our bugs. The
version we had, v0.60.0, had two advisories in packages our build
includes. We moved to v0.65.0, and gRPC to v1.86.0:

```bash
go get go@1.27.5 google.golang.org/grpc@v1.86.0 golang.org/x/net@latest
go mod tidy
```

Then the full test suite ran, as before every commit.

How did we find these? We asked [OSV](https://osv.dev), a public database
of advisories, about each version we use. Go's own tool,
`govulncheck ./...`, goes further: it also checks whether our code can
actually *reach* the vulnerable functions.

### Actions and Node.js

GitHub Actions such as `actions/checkout` are small JavaScript programs.
Each one says which Node.js version it needs. The versions we used asked
for Node.js 20, which GitHub has retired, so every run printed a warning
and ran them on Node.js 24 anyway. Version 7 of all three asks for
Node.js 24, so the warnings are gone. We checked first that v7 still
accepts every setting our workflows pass (`go-version-file`, `path`,
`retention-days` and so on).

### A test that stopped finding anything

This one is about testing, not upkeep. The weekly job ran seeds 1 to
100,000 each week. But the simulator is **deterministic**: the same code
and the same seed give exactly the same run. So while the code didn't
change, every week repeated last week's 300,000 runs exactly. The December 14
run printed the same numbers as December 7, down to the last digit. It
could never find a new bug.

The fix is to give each week new seeds. The suites now start at
`QUORUM_SIM_FIRST_SEED` (1 if unset), and the weekly job sets it from its
run number:

```
run 1: seeds        1 to 100,000
run 2: seeds  100,001 to 200,000
run 3: seeds  200,001 to 300,000
run 4: seeds  300,001 to 400,000   ← the next Monday
```

Over a year that's more than five million seeds per profile instead of the
same 100,000 again and again. A failing seed is still printed with its
exact replay command, so it doesn't matter how big the number gets.

Before switching, we ran the next block, seeds 300,001 to 400,000, on a
laptop (about eight minutes). These were 300,000 runs the cluster had never
been through: 15.6 million elections, 6.3 million crashes (920,000 of
them power cuts) and 12.7 million client operations checked by Porcupine.
There were zero violations. The numbers are close to the old block's but
not identical, which is exactly the point: these were different runs.

You can pick any range by hand too:

```bash
make sim-seeds SEEDS=10000 FIRST=1000001
```

### A note on the plan

Section 5 said "Snapshots (prompt 6)" and "ReadIndex (prompt 7)". Prompt 6
became correctness testing instead, so those numbers are out of date.
Snapshots and faster reads are still the next big pieces.

### Lesson

Code that isn't touched still ages: Go, libraries and CI tools all
publish fixes. And a test that passes every week isn't necessarily
testing anything. Check that it still explores something new.

---

## 7. Snapshots, fast reads, PreVote, CheckQuorum and metrics

### What we built

- **Snapshots and log compaction.** Every node regularly saves a copy of
  its whole key-value store (a *snapshot*) and throws away the log entries
  the snapshot replaces, in memory and on disk. The log stays small however
  long the cluster runs.
- **InstallSnapshot.** A follower that is so far behind that the leader has
  already thrown away the entries it needs gets the leader's snapshot
  instead, streamed in chunks.
- **ReadIndex.** Reads no longer go into the log. The leader answers them
  from memory, but only after checking it is still the leader.
- **PreVote and CheckQuorum.** A node cut off by a partition can no longer
  unseat a healthy leader when it comes back, and a leader cut off from the
  others steps down by itself.
- **Metrics.** Every node serves `/metrics` for Prometheus.

### Why the log must shrink

Until now every node kept every entry ever written, forever. Write
`color=red` and then `color=blue` a million times, and the store holds one
key while the log holds a million entries, in RAM and in the write-ahead
log. Two things got worse every day:

- **memory and disk** grew with *history*, not with the data;
- **restarts** replayed the whole history, entry 1 first.

The fix (Raft paper, section 7) is to notice that once entries 1 to 1000
are applied, the store *is* their result. Save the store, and entries 1 to
1000 are no longer needed:

```
before:  log = [1 2 3 ... 1000 1001 1002]            store = {color: blue}
after:   snapshot = "store as of entry 1000"  log = [1001 1002]
```

### Taking a snapshot

Each node does this on its own, every `SnapshotEvery` applied entries
(1,000 by default, flag `-snapshot-every`):

1. **Serialize the store.** `kv.Store.Snapshot` writes every key and value
   *and* the exactly-once session table (each client's last sequence
   number and answer). The session table must be in there: without it, a
   client's retry after a restart could be applied twice. Keys are written
   in sorted order, so two nodes with the same data produce the very same
   bytes.
2. **Tell Raft.** `Node.Compact(index, data)` remembers the snapshot and
   drops the entries it covers from memory.
3. **Save it, crash-safely.** `storage.RaftStorage.SaveSnapshot` writes
   `raft.snap` the careful way:

   ```
   write raft.snap.tmp → fsync it → rename it to raft.snap → fsync the folder
   ```

   A rename replaces a file in one step: after a crash you find either the
   old snapshot or the new one, never half of each. The file ends with a
   CRC-32C checksum, so a damaged snapshot is refused at startup instead of
   silently loading wrong data.
4. **Shrink the WAL.** The write-ahead log is rewritten the same way, with
   only a marker ("the log starts after entry 1000"), the latest
   HardState, and the entries after the snapshot.

**What if the power goes out in between?** We tested every point. Before
the rename: the old snapshot and old WAL are still there, as if nothing
happened. After the snapshot's rename but before the WAL's: the new
snapshot and the old, long WAL. Opening skips the WAL entries the snapshot
already covers. Leftover `.tmp` files are deleted at startup.

**Keeping a few entries.** Our first version threw away *every* entry the
snapshot covered. In a busy three-node cluster that backfired: a follower
just one batch of writes behind had to download a whole snapshot, because
the entries it needed were gone. Each follower installed 10 to 12
snapshots during 3,000 writes. So now a node keeps the last
`SnapshotKeep` entries before the snapshot in memory (by default as many
as `SnapshotEvery`). A follower a little behind catches up from those, and
only one that is far behind needs the snapshot. That brought it down to
0 to 5 snapshots per follower, mostly 0 (a little more on a busy machine,
where a follower falls further behind).

### InstallSnapshot

Picture a follower that was down while 10,000 writes happened. When it
comes back, the leader looks up the entries the follower needs, and finds
that it threw them away long ago. So it sends its snapshot instead
(Figure 13 of the paper):

```
leader → n4:  InstallSnapshot(term 1, snapshot of entries 1-3829, 31,793 bytes)
n4:           saves it, replaces its store with it, answers "I have up to 3829"
leader → n4:  AppendEntries(entries 3830-3845) ... and on as usual
```

The receiver follows Figure 13's last rules. If its log already has the
snapshot's last entry (same index *and* term), it keeps the entries after
it (rule 6). Otherwise its log disagrees with the leader's, and it throws
the whole log away (rule 7).

The order matters, as always. The snapshot is saved to disk *before* the
"I have up to 3829" answer goes out. If the node crashed after answering
but before saving, the leader would count on entries the node no longer
has.

**Big snapshots travel in chunks.** A snapshot can be far bigger than
gRPC's 64 MiB limit per message, so it goes through its own streaming call,
`SendSnapshot`, in chunks of 1 MiB. Each chunk says where its data goes
(its *offset*), and the last one says "done" and carries a checksum of the
whole snapshot. The receiver checks every offset and the checksum before
it hands the snapshot to Raft. Because snapshots have their own call,
heartbeats keep flowing while a big snapshot is on its way.

**Lost snapshots.** The leader does not resend a big snapshot on every
heartbeat. It sends plain heartbeats (which keep the follower from starting
an election) and resends the snapshot only if no answer came within an
election timeout.

### Restarting from a snapshot

A restarting node now loads `raft.snap` into its store, then replays only
the log entries after it. Our test node came back holding entry 1820 in
its snapshot and 181 log entries, instead of replaying 2,001 entries.

### ReadIndex: fast reads that are still correct

Until now a GET went into the log like a write: a disk write on every
node, a round trip, and an entry stored forever (until snapshots, anyway).
Reads are usually most of the traffic, so this made them as slow as
writes.

Why not just read the leader's memory? Section 6 showed why not: planted
bug (e) does exactly that, and Porcupine catches it. A leader cut off by a
partition doesn't know that the others have elected someone new, and keeps
answering with old data.

ReadIndex (Ongaro's thesis, section 6.4) is the fix. When a read arrives,
the leader:

1. **Makes sure it has committed an entry in its own term.** A brand-new
   leader may not know the latest commit index yet. Its no-op entry
   (section 4) fixes that. Reads that arrive before it commits wait.
2. **Writes down its current commit index** as the read's *read index*.
3. **Sends a round of heartbeats and waits for a majority to answer.** If a
   majority still accepts it as leader, no other leader existed when the
   read arrived, so no newer write can have committed.
4. **Waits until it has applied the read index**, then reads its own
   store.

Here is how that stops the stale read from section 6:

```
n2 is cut off; n4 becomes the new leader and commits put(k1, "3.11;")
client → n2:  get(k1)
n2:           read index = 33; heartbeats to n1, n3, n4, n5 ... no answers
              (no majority, so no answer for the client)
client:       times out, retries at n4, reads "3.11;"   ✓
```

Every heartbeat carries a round number (`Context`), and followers send it
back, so the leader knows which round each follower has answered. A read
uses no disk write and no log entry, just one heartbeat round. An answer
to a later round confirms every earlier one too, so busy readers share
rounds.

The flag `-log-reads` switches back to reads through the log, for
comparison.

**Planted bug (f)** skips step 3. With PreVote and CheckQuorum switched
off, Porcupine catches it on 23 of 1,000 seeds of the check profile. With
them on, on **none**. Why? Without the heartbeat round, ReadIndex becomes
what the thesis calls a *leader lease*. A leader that stops hearing from a
majority steps down (CheckQuorum) within an election timeout, before
anyone can replace it, because the others first wait an election timeout
(PreVote). That works only if every node's clock runs at the same speed.
In the simulator they do: every node ticks in lockstep. On real machines
clocks drift. A leader whose clock runs slow can keep "leading" after it
has been replaced, so leases are a bet on clocks, and the heartbeat round
is not. We kept it, and we run half the simulator's seeds without PreVote
and CheckQuorum, so bugs like (f) still show.

### PreVote: no more disruption by a returning node

Picture a five-node cluster where n3's network cable gets loose. n3 hears
nothing, so it starts an election: term 2. Nobody answers, so term 3,
term 4 ... After a minute it is at term 40. When the cable is fixed, n3's
messages carry term 40. Raft's rule is that any higher term makes a node
step down, so the healthy leader, still in term 2, steps down. The cluster
stops for an election that n3 usually can't even win (its log is behind).

With **PreVote** (thesis, section 9.6), a node whose timer runs out first
asks: "would you vote for me in the next term?" This is a `PreVote`
message. Neither side changes its term or its vote. The others say yes
only if they too haven't heard from a leader for an election timeout, and
if the asker's log is up to date. Only with a majority of yeses does the
node start a real election.

A cut-off node never gets a majority, so its term never moves:

```
without PreVote:  n3 cut off, term 2 → 3 → 4 ... → 21; rejoins; leader steps down
with PreVote:     n3 cut off, asks, nobody answers, asks again ... still term 2;
                  rejoins as a follower, nothing happens
```

The simulator checks it: without PreVote, a follower cut off for 200 ticks
unseated the leader when it came back in at least 15 of 20 seeds; with
PreVote, in none.

### CheckQuorum: a cut-off leader steps down

The opposite case: the *leader* gets cut off. Before, it kept thinking it
was leader until it heard a higher term, accepting client requests that
could never commit. With **CheckQuorum** (thesis, section 6.2), a leader
that hasn't heard from a majority within an election timeout steps down by
itself. Clients get "no leader, retry" at once instead of waiting for a
timeout.

Both are on by default (`DisablePreVote` and `DisableCheckQuorum` in the
server config, `-no-prevote` and `-no-check-quorum` in the simulator).

### A slow leader that CheckQuorum gave away

The first CI run of this work failed in an unexpected way. In the test
that writes 10,000 keys while one of three nodes is down, the cluster went
10 seconds with **no leader at all**. The node logs told the story: the
leader stepped down ("no word from a majority of the cluster for an
election timeout"), and then elections kept failing for 10 seconds.

Why didn't its follower answer in time? Every time a client write
arrived, the leader sent each follower *all* the entries it had not yet
confirmed. That's not wrong, just wasteful, and with 64 writers at once a
follower got the same 16 entries dozens of times over. Working through
that pile, it answered later and later, until CheckQuorum (rightly)
decided the leader had lost its majority. Before CheckQuorum the same
waste had only made writes slow, so nobody noticed.

The fix: a new entry goes only to followers that have no AppendEntries
waiting for an answer. The others get it in the next batch, sent as soon
as they answer (or with the next heartbeat, if a message was lost). The
10,000 writes went from 26 seconds to 9.6.

Two lessons. A feature that makes a system *react* to slowness (here
CheckQuorum) turns a hidden performance problem into an outage, so test
under load. And **timeouts must fit the machine**: an election timeout has
to be longer than a busy node takes to answer a vote. The heavy-write
tests now use 400-800 ms, as a loaded production cluster would, instead of
the 75-150 ms the other tests use. The race detector, which CI always
runs, makes every node several times slower.

### Metrics

`curl localhost:8081/metrics` returns plain text in the Prometheus format,
which monitoring tools understand. Here is node 4 from the Try-it demo
below, right after it caught up from a snapshot:

```
quorum_term 2
quorum_is_leader 0
quorum_commit_index 5893
quorum_applied_index 5893
quorum_apply_lag 0
quorum_log_entries 51
quorum_log_bytes 1671
quorum_snapshot_index 5842
quorum_snapshots_total{source="taken"} 0
quorum_snapshots_total{source="installed"} 1
quorum_elections_total 0
```

So n4 holds 51 log entries (1,671 bytes of WAL) after 5,893 writes, and it
installed one snapshot. Its latency counters were zero because clients
talked to the leader. The leader, n5, showed:

```
quorum_proposal_latency_seconds_bucket{le="0.01"} 0
quorum_proposal_latency_seconds_bucket{le="0.025"} 879
quorum_proposal_latency_seconds_bucket{le="+Inf"} 3891
quorum_proposal_latency_seconds_sum 129.649014019
quorum_proposal_latency_seconds_count 3891
```

3,891 writes took 129.6 seconds in all: 33 ms on average, and none under
10 ms. That is the price of durability on a Mac, where Go's fsync makes the
disk itself confirm the write, and every write waits for an fsync on the
leader and then on a follower. Snapshots make no difference here; they
only keep the log small.

- **apply lag**: entries committed but not yet applied. It should stay near
  0; if it grows, the node can't keep up.
- **log entries / log bytes**: should stay near `SnapshotEvery` plus
  `SnapshotKeep`, however long the cluster runs.
- **elections**: should stay low. A climbing count means an unstable
  network or overloaded nodes.
- **latency histograms**: how many writes (or reads) finished within 0.5 ms,
  1 ms, 2.5 ms, and so on. From those buckets Prometheus can compute, say,
  "99% of writes take under 8 ms".

A *histogram* is a row of counters, one per time limit. A write that took
3 ms adds 1 to the "5 ms" counter and to every bigger one. We wrote the
format by hand (about 100 lines) rather than adding a library.

`quorum-cli status` now shows each node's snapshot index and how many
entries its log holds.

### How it's tested

- **Snapshots in Raft:** compaction, a follower catching up from a
  snapshot then from the log, Figure 13's rules 6 and 7, a lost snapshot
  resent only after an election timeout, restarts from a snapshot, kept
  entries sparing a follower the snapshot.
- **Storage:** the WAL shrinks; a crash at each step of saving a snapshot
  (half-written temp file, snapshot renamed but WAL not rewritten,
  half-written temp WAL) reopens consistently; a damaged snapshot is
  refused.
- **Store snapshots:** a restored store answers every later command
  (retries and stale requests included) exactly like the original, and a
  fuzz test fed it about 10 million random inputs.
- **Transport:** a 3 MiB snapshot arrives intact in 49 chunks; damaged,
  out-of-order, oversized and unfinished streams are refused.
- **Real cluster:** under nonstop writes (3,000, from 64 writers) no node's
  log grew past about 210 entries or 4 KB of WAL. A follower offline for
  10,000 writes caught up with exactly one InstallSnapshot.
- **Simulator:** every profile now snapshots (the check profile every 16
  entries), and half the seeds run with PreVote and CheckQuorum. In 1,000
  seeds per profile there were 42,000 snapshots taken, 4,500 installed
  from a leader, and 137,000 client operations checked by Porcupine, with
  zero violations. Power cuts hit 476 times *while a node was saving a
  snapshot*, its own or the leader's, before or right after it was written.
  Every node recovered, and every history was linearizable.
- **Planted bugs:** all six are caught. (e) and the new (f) are caught by
  Porcupine; the seeds changed, since snapshots and ReadIndex change every
  run. `go run ./cmd/quorum-sim -seed 133 -check -bugs stale-read` shows
  (e) now.

### Try it

Start a cluster that snapshots every 200 entries, write 2,000 keys, and
watch the log stay small:

```bash
QUORUM_FLAGS="-snapshot-every 200" scripts/cluster.sh start
scripts/cluster.sh fill 2000
bin/quorum-cli status
curl -s localhost:8081/metrics | grep -E 'log_entries|log_bytes|snapshot'
```

Then kill a node, write more, and watch it catch up from a snapshot:

```bash
scripts/cluster.sh kill 4
scripts/cluster.sh fill 2000
scripts/cluster.sh start-node 4
curl -s localhost:8084/metrics | grep snapshots_total
grep snapshot .cluster/n4.log
scripts/cluster.sh clean
```

And in the simulator:

```bash
go run ./cmd/quorum-sim -seed 42
go run ./cmd/quorum-sim -seed 7 -check
go run ./cmd/quorum-sim -seed 133 -check -bugs stale-read
go test -v -run 'PlantedBugs|PowerCutsWhileSnapshotting|IsolatedFollower' ./sim
```

## 7.1 The browser demo: Go running in a web page

`demo/` is a web page that shows a five-node cluster. You can kill the
leader, cut the network and store a key. Nothing on it is a cartoon of Raft:
it runs the same `raft/`, `replica/` and `kv/` code as the real server. Only
the network, the disks and the clock are simulated, by the simulator from
sections 3 and 6.

### What is WebAssembly?

A browser normally runs JavaScript only. **WebAssembly (WASM)** is a second
kind of program browsers can run: a compact file of low-level instructions,
like the program files on your computer, but for an imaginary machine that
every browser knows how to imitate. Go can produce such a file:

```bash
GOOS=js GOARCH=wasm go build -o demo/quorum.wasm ./cmd/quorum-wasm
```

`GOOS` and `GOARCH` normally say things like "Linux on Intel". Here they say
"a JavaScript host, on the WebAssembly machine". No Raft code had to change
for this, and that is the reward for a rule from section 3: `raft/` never
touches the network, the disk or the clock. A browser gives a program no
sockets and no disk, so a Raft that needed them could not run there.

### The JavaScript bridge

A WASM program is sealed in a box: it cannot see the page. JavaScript can see
the page, but not inside the box. The **bridge** is a small counter window
between them.

- `wasm_exec.js` comes with Go. It starts the program and translates basic
  things such as numbers and strings.
- `cmd/quorum-wasm/main.go` opens the window. It puts an object named
  `quorum` on the page whose functions are really Go functions:

```go
"killLeader": action(func([]js.Value) error { return s.KillLeader() }),
```

- `demo/app.js` calls them. Twenty times a second it does this:

```js
quorum.step();                          // Go: move the cluster on by one tick
state = JSON.parse(quorum.state());     // Go: describe everything, as text
drawState();                            // JavaScript: draw it
```

So Go does all the thinking and JavaScript does all the drawing. The state
crosses the window as JSON (plain text), which both sides understand. A
button is the same in the other direction: a click calls
`quorum.killLeader()`, Go crashes that node, and the next picture shows it.

### Following one click on "Kill leader"

1. `app.js` calls `quorum.killLeader()`.
2. The simulator throws away the leader's memory and keeps its disk.
3. `app.js` keeps calling `quorum.step()`. The other nodes hear no
   heartbeats, and after 45 to 89 ticks one asks for votes.
4. The votes appear in `quorum.state()` as messages with "sent at tick 214,
   arrives at tick 219". JavaScript only slides a dot between two circles.
5. A node wins the next term. Each term has its own colour, so the new
   colour spreads over the nodes, the messages and the log entries.

### What had to be added

The simulator could run by itself but had no steering wheel.
`sim/interactive.go` adds one:

- `Split` and `Heal` cut and repair the network by hand.
- `AddClient` and `StartOp` add a client that does only what it is told. It
  is a normal client otherwise: it follows redirects, retries, and its
  operations go into the history that gets checked.
- `InFlight` lists the messages on their way, for the animation.

None of them uses the run's random numbers unless called, so every old seed
still gives exactly the same run.

`internal/demo` holds the page's logic in ordinary Go. That matters for
testing: code in the bridge can only run in a browser, so the bridge has no
logic, and everything worth testing is tested by `go test`.

### Is the PASS real?

Yes. After client requests finish, the page gives the history of *all*
requests so far, yours included, to Porcupine, the same checker the tests
use. A green light that can never turn red proves nothing, so
`TestCheckCatchesStaleReads` plants bug (e) in the demo's cluster, cuts off
the leader, reads an old value from it, and requires the check to fail.

Checking stays cheap because only three clients exist, so at most three
operations ever overlap. An hour of traffic is checked in about a
millisecond (natively; WASM is slower).

### What is simulated, honestly

- One browser tab plays all five nodes. There is no real network.
- Messages take 4 to 7 ticks, 0.2 to 0.35 seconds, so you can see them. A
  real local network is hundreds of times faster, and the timeouts are
  stretched to match.
- "Disks" are memory in the tab. Reloading the page starts over, with the
  same seed: the same clicks at the same ticks give the same run.

### Try it

```bash
make demo-serve      # then open http://localhost:8090
```

1. Put a key, kill the leader, and get the key after the election.
2. Cut the network. The two cut-off nodes keep outlined (uncommitted)
   squares. Heal it, and watch the majority's entries replace them.
3. Kill three nodes and put a key: the request waits. Restart one node, and
   it goes through.

---

## 8. Sharding, part 1: the shard controller

### What we built

- **Shards.** Every key now belongs to one of 64 *shards*, picked by hashing
  the key.
- **Configurations.** A numbered list that says which *group* of servers owns
  each shard.
- **The shard controller.** The service that keeps those configurations. You
  can add a group (**Join**), remove one (**Leave**) and read a
  configuration (**Query**). It runs on our own Raft, so it survives crashes
  like the key-value store does.
- **Rebalancing.** After a Join or Leave the shards are spread evenly again,
  and as few of them as possible move.
- **Tests in the simulator,** with crashes, partitions and power cuts, and a
  seventh planted bug.

This is only the first part. Nothing uses the configurations yet: data is
stored and served exactly as before.

### Why shards?

So far every node stores every key, and one leader handles every write. Add
more nodes and the data gets safer, but the cluster doesn't get bigger or
faster: every node still does all the work.

To grow, you split the keys. Several **groups** each take a part of them.
Every group is a small Raft cluster of its own, with its own leader, so five
groups can take five writes at the same time.

Somebody has to know which group has which keys. That's the shard
controller:

```
key  ── hash ──►  shard  ── configuration ──►  group  ──►  its servers
"color"             41                           g2         g2-a, g2-b, g2-c
```

### Why not hash a key straight to a group?

With three groups you could say "group = hash % 3". It works until you add a
fourth group and it becomes "hash % 4". Then three out of four keys belong to
a different group than before, and most of the data has to move.

With shards in between, the first step never changes. "color" is in shard 41
today and forever. Only the second step changes, and only for the shards that
the new group takes over: 16 of 64, a quarter, which is exactly its share.

That is why the number of shards is fixed. If 64 ever became 65, "color"
would be in another shard, and so would nearly every key.
`TestOfNeverChanges` writes down a few keys and their shards, so nobody
changes this by accident.

**The hash** is CRC-32, the checksum that zip files use, modulo 64. The
important part is that it gives the same answer on every machine, every time.
Go's built-in map hash doesn't: it is different each time a program starts.

### Configurations

A configuration says two things: which groups exist (and their servers), and
which group owns each of the 64 shards. Configuration 0 has no groups. Every
Join or Leave makes the next number. This is a real run (you can repeat it,
see the end):

| Number | What happened | Shards per group |
|---|---|---|
| 0 | the start | nobody owns anything |
| 1 | g3 joins | g3: 64 |
| 2 | g3 leaves | nobody owns anything |
| 3 | g2 joins | g2: 64 |
| 4 | g6 joins | g2: 32, g6: 32 |
| 5 | g7 joins | g2: 22, g6: 21, g7: 21 |
| 6 | g8 joins | g2: 16, g6: 16, g7: 16, g8: 16 |
| 7 | g4 joins | g2: 13, g4: 12, g6: 13, g7: 13, g8: 13 |

Old configurations never change and are never thrown away. The next parts
need that: when shards move, both groups have to agree on *which* change they
are in the middle of, and a number is the simplest way to say it.

| Request | Answer | Refused if |
|---|---|---|
| Join(group, servers) | the new configuration | the group is already there |
| Leave(group) | the new configuration | there is no such group |
| Query(number), or the latest | that configuration | that number doesn't exist yet |

### Rebalancing

Three rules, in order of importance:

1. **Every node gets the same result.** More on this below.
2. **Even.** No group has two shards more than another. 64 shards on 3 groups
   is 22, 21 and 21.
3. **As few moves as possible.** Later, every move means copying data.

Rules 2 and 3 pull on one small detail: who gets the extra shard when 64
can't be divided evenly? Say g1 and g2 have 32 shards each, and g3 joins:

```
extra shard to g3:   g1 21   g2 21   g3 22     22 shards move
extra shard to g1:   g1 22   g2 21   g3 21     21 shards move
```

Both are even, but the second one saves a move, because g1 already has that
shard. So the rule is: **the extra shards go to the groups that have the most
now.** After that every group keeps what it has, up to its share, and only
the rest moves. When a group joins, shards move only *to* it. When a group
leaves, only *its* shards move.

### The same result on every node

The controller is a **state machine** on top of Raft. Raft makes sure that
every node has the same log. Every node then carries out the same commands in
the same order, and works out the new configuration *by itself*. That only
works if the same input always gives the same output.

Go has a famous trap here:

```go
for id := range groups { ... }   // groups is a map
```

Go walks a map in a random order, a different one each time, on purpose. Say
g2 and g6 have equally many shards, and one of them gets the extra one. If
the rebalancing used that loop, one node might pick g2 and another node g6.
Both results are fine on their own. But now two nodes disagree about who owns
a shard, and nobody has noticed. So the group IDs are always sorted first.

### One Raft core for two services

`replica/` used to be "the key-value store on Raft". It's now "any state
machine on Raft". A state machine says how to write a command into the log,
how to carry it out, how to answer a read, and how to save and load a
snapshot. The key-value store is one, and the shard controller is the
second. Everything hard (waiting for a majority, ReadIndex, retries after a
leader change, snapshots) is written once.

For the key-value store nothing changed. We ran the simulator 988 times, with
different seeds and settings, before and after. Every line it printed was the
same.

### A retried request is carried out once

A client that gets no answer sends its request again. It can't know whether
the first one was lost, or only the answer. Here is the end of the run from
the table above:

```
tick  197  client c1 sends join(g4) (request #6) to n1
tick  199  n1 adds c1's join(g4) to its log as entry 11 (term 2)
tick  200  n1 crashes (down for 29 ticks)
tick  219  n3 wins term 3 with votes from n2, n3 and n4 and becomes LEADER
tick  222  n3 COMMITS entries 11-12: c1's join(g4) and a no-op. ...
tick  222  n3 makes configuration 7 (...): g4 joins and takes over 12 shards
tick  240  client c1 sends join(g4) (request #6) to n3
tick  242  n3 adds c1's join(g4) to its log as entry 13 (term 3)
tick  245  n3 COMMITS entry 13: c1's join(g4). ...
tick  247  client c1 gets its answer: join(g4) → configuration 7 (...), after 50 ticks
```

The Join is in the log twice, as entries 11 and 13. But entry 13 made no new
configuration: the controller saw that it had already done client c1's
request number 6, and gave the same answer again. As in the key-value store,
it remembers the latest request number and outcome of every client. That
memory is part of the replicated state, so n3 has it although n1 took the
first request.

What if it carried out both? Imagine that someone removes g4 between the two.
Then the late copy would bring it back, and nobody asked for that. This is
why Join and Leave *must* have a client ID and a request number. The
controller refuses them without.

**Refusals must be remembered too.** This surprised us. "The group is already
there" changes nothing, so why keep it? Because a second copy of the request
may still be on its way. If it arrives after the group has left, it suddenly
succeeds, although the client was already told "refused". When we tried it
without that memory, the simulator found this in 30 of 1,000 seeds.

### How it's tested

**The rules, judged by a second opinion.** `shard.CheckChange` looks at two
configurations in a row and checks the rules: the next number, one group more
or less, every shard owned, evenly spread, fewest moves. It shares no code
with the rebalancing, so a slip in one of them doesn't hide in the other. A
third test tries *every* way to hand out the extra shards and compares.

**In the simulator.** Five nodes run the real controller code. Five clients
add, remove and read eight groups, all at once, while nodes crash, power
fails and the network splits. During every run a referee checks that all
nodes make the same configurations, and that each one follows the rules.
Afterwards Porcupine checks every answer the clients got: could *one*
controller, that never fails and gets every request once, have given these
answers?

| Seeds | Crashes (power cuts) | Partitions | Configurations | Repeated requests in the logs | Operations checked | Violations |
|---|---|---|---|---|---|---|
| 1,000 (every push) | 10,639 (3,667) | 7,404 | 39,040 | 10,877 | 113,838 | 0 |
| 20,000 (one run on a laptop) | 213,052 (74,366) | 148,060 | 784,158 | 216,644 | 2,288,782 | 0 |

"Repeated requests" are the ones that were in the log more than once, like
entry 13 above. None was carried out twice.

**Planted bug (g), unstable-rebalance.** It makes the mistake described
above: every node goes through the groups in its own order. The nice thing
about this bug is that no node does anything wrong *on its own*. Every
configuration is even, with the fewest moves. With one or two groups the
nodes don't even disagree, because 64 divides evenly. The third group is
where it breaks:

```
tick   44  SAFETY VIOLATION (State Machine Safety): n5 and n1 applied the same
           commands, but disagree on configuration 3: shard 21 belongs to g8 on
           n5, but to g3 on n1
```

It's caught in all 1,000 seeds, by the referee and by Porcupine.

**More bugs, just to be sure.** We also broke the code in other ways, ran the
same 1,000 seeds, and threw the changes away again:

| The mistake | Seeds that failed | Caught by |
|---|---|---|
| retried requests are carried out again | 991 | Porcupine |
| refusals are not remembered | 30 | Porcupine |
| a snapshot leaves out who asked for what | 996 | the referee: nodes disagree |
| extra shards go to the lowest ID, not to who has the most | 1,000 | the referee: too many moves |
| a real `range` over the map | 1,000 | the referee: nodes disagree |

### Two small finds along the way

- **The story told a lie.** Since section 7, reads don't go into the log. But
  the simulator still printed "n3 adds c2's get(k0) to its log". Only the
  text was wrong, and now it's right.
- **A test that failed on slow machines.** One CI run failed in a server test
  that has nothing to do with sharding. It needs the same leader all the
  time, but on a slow machine the leader sometimes loses its job after 75 ms.
  We made our laptop slow on purpose and saw it fail in 63 of 288 runs. With
  longer timeouts it was 0 of 288.

### What isn't there yet

- **No group uses it.** The key-value servers don't know about shards. A
  server that gets a key of another group's shard doesn't refuse it.
- **Nothing moves.** When a configuration changes, no data is copied.
- **You can't start a controller yet.** It runs in the simulator. There is no
  program, HTTP address or `quorum-cli` command for it.
- **It trusts you.** It won't notice if you list the same server in two
  groups, and all groups get equal shares, however big their machines are.

### Try it

```bash
go run ./cmd/quorum-sim -controller -seed 31 -ops 14
go run ./cmd/quorum-sim -controller -seed 7 -check
go run ./cmd/quorum-sim -controller -seed 1 -check -bugs unstable-rebalance
go test -v ./shard
go test -v -run 'ShardController|PlantedBugs' ./sim
```

The first command is the run from the table. The third one fails on purpose:
it's planted bug (g).

## 9. Sharding, part 2: several groups

### What we built

- **Data groups.** Several Raft clusters now share the keys. Each group stores
  only the shards it owns. Asked for any other key, it answers **"wrong
  group"**.
- **A shard controller you can start.** The program from part 1 now runs on
  real servers, with `quorum-cli join`, `leave` and `query`.
- **A client that finds its way.** It looks up which group owns a key, asks
  that group, and looks again if the answer is "wrong group".
- **Several groups in one Join,** and a check that no server is in two groups.
- **A script** that starts a controller and two groups on one computer.
- **A simulator for the whole thing,** with four clusters at once, a new rule
  to watch, and planted bug (h).

One thing is still missing, and it's a big one: data can't move from one group
to another. More on that below.

### The parts

```
                    ┌──────────────────────┐
  who owns what?    │   shard controller   │    what is mine?
 ┌─────────────────►│  configuration 1:    │◄──────────────────┐
 │                  │  shards  0-31 → g1   │                   │
 │                  │  shards 32-63 → g2   │                   │
 │                  └──────────────────────┘                   │
client                                                         │
 ├── "dog"   is in shard 61, so ask ──►  group 2  (3 nodes) ───┤
 └── "fruit" is in shard 23, so ask ──►  group 1  (3 nodes) ───┘
```

That's nine nodes in three clusters. Each cluster elects its own leader and
keeps its own log. Group 1 knows nothing about group 2's keys, and doesn't
need to.

It's all one program, `quorum-server`, with three jobs:

| Start it with | It is |
|---|---|
| nothing special | one cluster that stores everything, exactly as before |
| `-controller` | a node of the shard controller |
| `-group 2 -controllers http://...` | a node of data group 2 |

The three only differ in *what* they replicate. The loop around it (disk,
network, clock, elections) is the same Go code for all of them. Go's
**generics** make that possible: `node[C, R]` is a node for commands of any
type `C` with answers of any type `R`.

### "Wrong group"

Why does a group have to check at all, if clients look up the right one? A
client can be wrong. Its list may be old, or it may have a bug.

Imagine that group 1 doesn't check, and somebody asks it for "dog", which
group 2 has. Group 1 looks into its own store and says "no such key". That
sounds like a normal answer, and it's a lie. A write is even worse: group 1
would say "saved", and nobody who asks the right group will ever see it.

So the group says no:

```
$ curl -i 127.0.0.1:8711/kv/color
HTTP/1.1 421 Misdirected Request
Quorum-Wrong-Group: 1

wrong group: shard 41 belongs to group 2 in configuration 1
```

The number in the header says which configuration the group goes by. The
client then reads the configuration again, and sends the *same* request, with
the same request number, to the group it finds there.

### How a group learns what it owns

A new group knows nothing, so it refuses everything. Its leader asks the shard
controller ten times a second: is there a configuration yet? Once there is, it
doesn't just start to serve. It first puts the configuration **into the
group's own log**, like a write.

Why the log? All nodes of a group must agree on every single request: carry it
out, or refuse it? If each node learned the configuration at some moment of
its own, one node could carry out a write that another one refused, and their
data would differ. The log gives them one order for everything:

```
entry 1   (a new leader's empty entry)
entry 2   put color blue      refused: no configuration yet
entry 3   configuration 1     from here on, shards 32-63 are ours
entry 4   put color blue      carried out
```

That's why the check comes when an entry's turn has come, and not only when
the request arrives.

A nice extra: the configuration is now saved in the group's log and
snapshots. The group doesn't need the controller any more, and keeps working
when the whole controller is down.

### A refusal must leave no trace

Entry 2 and entry 4 above are the *same request*, sent twice. This really
happens. Here it is in the simulator (you can repeat it, see the end):

```
tick   36  g2       n2 COMMITS entry 2: c1's put(k0, "1.1;"). ...
tick   37  g2       client c1 gets its answer: put(k0, "1.1;") → refused, wrong
                    group: this group has no configuration yet, so it owns no shards
tick   46  g1       client c1 sends put(k0, "1.1;") (request #1) to n1
tick   51  g2       n2 goes by configuration 1 (...) from now on: g2 serves 32 shards
tick   58  g1       client c1 gets its answer: put(k0, "1.1;") → refused, wrong
                    group: shard 63 belongs to group 2 in configuration 1
tick   65  g2       client c1 sends put(k0, "1.1;") (request #1) to n2
tick   90  g2       n2 COMMITS entry 4: c1's put(k0, "1.1;"). ...
tick   92  g2       client c1 gets its answer: put(k0, "1.1;") → ok
```

Remember how a store recognises a retry: it keeps the number of each client's
latest request. In tick 37 it must *not* do that. If g2 noted "I have seen
request 1 of c1", it would think in tick 90 that this is only a retry, and
skip it. The client would hear "ok", and the write would be gone. We tried
that on purpose, and it broke more than half of all simulated runs.

In part 1 it was the other way round: the controller *must* remember its
refusals. The difference is what a refusal means. "The group already exists" is
the final answer to that request. "Wrong group" says: I haven't dealt with
this, ask somebody else.

**One counter for all groups.** The client numbers its requests 1, 2, 3, ...
no matter which group they go to. Group 1 may see 1, 2 and 5, and group 2 sees
3 and 4. That's fine. The rule only needs numbers that go up.

### The big limit: everybody stays on the first configuration

Say g1 and g2 have been storing data for a week. Now g3 joins. The controller
makes configuration 2, and gives g3 a third of the shards. What happens if
everybody uses it right away?

```
configuration 1:   shard 61 → g2      "dog" is in g2's store
configuration 2:   shard 61 → g3      g3's store is empty: "no such key"
```

The data isn't lost, it's still at g2. But nobody asks g2 any more, so it
*looks* lost. Before g3 may take over, g2 has to hand over its data. That is
part 3.

Until then there is one simple rule: **every group and every client stays on
the first configuration that has groups.** That's always number 1. In the code
it's one constant, `shard.InUse`, with this explanation next to it.

What that means for you:

- **The groups of the first Join store everything, for good.** So name all of
  them in one Join.
- You can still add and remove groups. The controller makes configurations 2,
  3, 4 ..., and `query` shows them. But a group that joins later gets nothing
  to do.
- **A group that has left still has its data. Keep it running.** `quorum-cli`
  reminds you.
- If the first Join was a mistake, there is no way back, except stopping
  everything, deleting the data of the controller *and* the groups, and
  starting again. That's why `quorum-cli join` first asks the nodes which
  group they are in, and refuses if you mixed them up.

### Why one Join must take several groups

With one group per Join, the first configuration would have a single group. It
would own all 64 shards, and with the rule above, every other group would
never get any. So now a Join can name several:

```bash
quorum-cli join 1=http://...,http://...,http://... 2=http://...,http://...,http://...
```

It's all or nothing. If one of the groups can't be added, none is.

### One server, one group

A Join is refused if a server is listed twice, or already belongs to another
group. That is almost always a copy-and-paste mistake, and a nasty one:
requests for group 2 would arrive at a node of group 1.

To compare addresses, the controller first writes them all in one way:
`HTTP://Host:8711/` and `http://host:8711` are the same server. It can't see
everything, though. `localhost` and `127.0.0.1` are the same computer, but two
different names, and it takes them for two servers.

### How it's tested

**On real servers.** One test starts nine programs, a controller and two
groups. While three clients write to both groups, it kills the leader of each
of the three clusters with SIGKILL, and adds a third group that doesn't even
run. At the end every write that was answered "ok" must be there exactly once,
in the right group.

**In the simulator.** Four clusters run together: a controller and three
groups, each with its own crashes, power cuts and network splits. Two admins
add and remove groups all the time. Five clients read and write.

The clients have a deliberate flaw. Half of the time they take the *newest*
configuration instead of number 1. A correct client would hardly ever ask the
wrong group, so the check would almost never be needed, and a test that never
needs it proves nothing. With these clients it's needed about ten times per
run.

The referee has a new rule, **Shard Ownership**: every group must go by the
real configuration 1, and may only answer for, and store, keys of its own
shards. And Porcupine looks at the answers of *all* groups together: do they
fit one single copy of the data?

| Seeds | Crashes (power cuts) | Partitions | "Wrong group" answers | Repeated requests in the logs | Operations checked | Violations |
|---|---|---|---|---|---|---|
| 1,000 (every push) | 22,350 (2,884) | 29,621 | 10,396 | 9,435 | 116,235 | 0 |
| 20,000 (one run on a laptop) | 445,979 (57,293) | 592,406 | 206,372 | 186,433 | 2,329,413 | 0 |

**Planted bug (h), serve-unowned.** A group skips the check and serves
whatever it is asked for. The first seed catches it:

```
tick  152  g1  SAFETY VIOLATION (Shard Ownership): n2 of g1 stores k0, but
               shard 63 belongs to g3 in configuration 1
```

Is that rule only about tidiness? No. Without the referee, the clients' answers
alone give the bug away in 37 of 40 runs, because data really seems to get
lost.

**More bugs, just to be sure.** As in part 1, we broke the code in other ways,
ran 1,000 seeds, and threw the changes away again:

| The mistake | Seeds that failed | Caught by |
|---|---|---|
| a "wrong group" answer is remembered as the client's latest request | 588 | Porcupine |
| writes are checked only when they arrive, not when their turn comes | 56 | the referee, 35 also by Porcupine |
| a group serves everything until it has a configuration | 44 | the referee, 28 also by Porcupine |
| reads are checked only when they arrive | 13 | the referee, 4 also by Porcupine |
| a snapshot leaves out the configuration | 1,000 | the referee: nodes disagree |
| a group is off by one when it works out a key's shard | 341 | the referee |

The smaller numbers are the interesting ones. These mistakes only matter if a
request arrives in the short moment before a group has its configuration.
That's hard to hit by hand, and easy to miss in a normal test.

**The old behaviour.** We ran the tests of release v1.0 against the new code,
replaced the nodes of a running v1.0 cluster one by one with new ones while
writing to it, and let a script click through the browser demo. The simulator
prints exactly the same as before for 1,320 runs with a single cluster.

### Four small finds along the way

- **The Mac was faster.** The script first put group 2 on port 8021. One node
  didn't start: macOS itself listens there, for an old helper program for file
  transfers (`ftp-proxy`). Now the ports are 8701 to 8723. And if a node stops
  right after the start, the script says so and shows you why.
- **"key not found" was a value.** For a missing key, the Go client returned
  "not found", which is right, and next to it the text of the error page as
  the value. Now there's no value.
- **A port that was free a moment ago.** One CI run failed with "address
  already in use". The tests asked the system for a free port, let go of it,
  and started a server on it a moment later. In between, the system had given
  it to somebody else. With more servers in the tests, that had to happen some
  day. Now the tests take their ports from a range that the system never gives
  away by itself, and every test program has a part of it to itself.
- **The referee was late.** We also ran the simulator with odd settings, such
  as a snapshot after every single entry and lots of power cuts. One run in
  4,600 broke Shard Ownership: a group used a configuration that nobody had
  made, said the referee. The group was right. The controller's leader had made
  it and sent its answers, and then lost its power while it saved a snapshot.
  The referee wrote down what a node had done only if the node survived that
  moment. Now it writes it down first. Afterwards 8,400 such runs passed.

### What isn't there yet

- **Moving data** (part 3). The big limit above goes away with it.
- **Operations on several keys at once.** Two keys can be in two groups, and
  no group can do something for both of them.
- **Bigger shares for bigger machines.** Every group gets equally many shards.

### Try it

```bash
scripts/shards.sh start
scripts/shards.sh cli put color blue
scripts/shards.sh cli query
scripts/shards.sh fill 200
scripts/shards.sh status
curl -i 127.0.0.1:8711/kv/color
scripts/shards.sh kill-leader g2
scripts/shards.sh cli get color
scripts/shards.sh cli join 3=http://127.0.0.1:8731
scripts/shards.sh cli get color
scripts/shards.sh clean
```

"color" is in shard 41, which belongs to group 2. So the `curl` line asks the
wrong group on purpose. The `join` adds a group that isn't running. Nothing
breaks, because everybody stays on configuration 1.

In the simulator:

```bash
go run ./cmd/quorum-sim -data-groups 2 -seed 10 -ops 8
go run ./cmd/quorum-sim -data-groups 3 -seed 7 -check
go run ./cmd/quorum-sim -data-groups 3 -seed 1 -check -bugs serve-unowned
go test -v -run 'Sharded|PlantedBugs|Unowned' ./sim
```

The first command is the run with the refused request from above. The third
one fails on purpose: it's planted bug (h).

## 10. Sharding, part 3: moving shards

### What we built

- **Shards move.** A group that joins takes over its share of the data. A
  group that leaves hands over everything it has. Clients keep reading and
  writing all the time. The rule "everybody stays on the first configuration"
  from section 9 is gone.
- **A clear answer to "can I switch this group off now?"** `quorum-cli leave`
  waits, and says `SAFE TO SHUT DOWN` when it is.
- **A client that follows** a shard from group to group.
- **Groups can come back.** A group that has left can join again, even on new
  computers with empty disks.
- **A simulator in which shards move all the time,** with two new rules to
  watch and three new planted bugs: (i), (j) and (k).
- **A tour** that shows all of it in ten seconds:
  `scripts/shards.sh show-move`.

### The life of a shard that moves

The key "dog" is in shard 61, and group 2 has it. Now group 3 joins, and
configuration 2 gives shard 61 to group 3. This is what happens:

```
 group 2, the old owner                               group 3, the new owner

 serving   answers for shard 61
 leaving   goes on answering
                                 "are you ready?" ─►
                                            ◄─ "no"
                                 "are you ready?" ─►
                                           ◄─ "yes"   arriving  says "not here yet"
 stopped   says "wrong group"
                                     first piece ──►
                                        ◄─ "got it"
                                      last piece ──►
                                    ◄─ "got it all"   serving   answers for shard 61
 gone      deletes its copy
```

Three things are true at every moment, and they are the whole idea:

1. **Never do two groups answer for a shard.** Group 3 gets the last piece only
   after group 2 has stopped. For a moment *nobody* answers. That's fine, the
   client waits and asks again. Two groups that both answer would be a
   disaster: each would take writes that the other one never hears of.
2. **There is always a group with the whole shard,** on a majority of its
   nodes. Group 2 deletes its copy only after group 3 has said "got it all".
   And group 3 says that only when all of it is safely in its log.
3. **The old owner goes on until the new one is ready.** If group 3 is down,
   nothing breaks. Shard 61 just stays where it is for now.

The other shards don't notice any of this. Each shard has a small key-value
store of its own now. So one can be stopped, packed up and sent, and nobody
has to touch the others.

### One configuration at a time

The controller can make configurations much faster than data can move. Say
there are three new ones at once:

```
configuration 4:   shard 61 → g2
configuration 5:   shard 61 → g3
configuration 6:   shard 61 → g1
```

It's tempting to go straight to number 6. But who sends the data to g1 then?
Is it still with g2? Or already with g3? Everybody would have to ask around.

So every group goes through the configurations one at a time and in order. It
starts the next one only when all of its shards have moved for this one. Then
there's never a doubt: a shard always comes from its owner in the
configuration before. g2 sends it to g3, and a little later g3 sends it to g1.
That's one trip more than necessary, and it's worth it.

### Every step is in a log

What if the leader of group 2 crashes in the middle of a move? What it had in
memory is gone. So everything that must not be forgotten goes through the
group's Raft log first, like a write:

| Entry | In the log of | From here on |
|---|---|---|
| configuration 2 | both groups | they know which shards come and go |
| stop(shard 61) | group 2 | shard 61 isn't served there any more |
| a piece of shard 61 | group 3 | the piece is safe. With the last one, group 3 serves the shard |
| delete(shard 61) | group 2 | the copy is gone |

The next leader finds in its log how far things are, and goes on from there:

| The leader of group 2 crashes ... | The next leader ... |
|---|---|
| before "stop" | asks "are you ready?" again. The shard was served all the time |
| after "stop" | asks group 3 how much it has, and sends the rest |
| after the last piece | asks, hears "got it all", and deletes the copy |

A new leader can't always know what the last one has just done. So a step can
end up in a log twice. That does no harm: every step names its shard and its
configuration, and if it isn't its turn, it changes nothing.

### The retry records move along

A store remembers the latest request of each client, so that a retry isn't
done twice (section 5). But what if the retry goes to *another group*? Here it
is in the simulator:

```
tick  131  g3   client c1 sends put(k0, "1.2;") (request #2) to n3
tick  137  g3   n3 COMMITS entry 33: c1's put(k0, "1.2;"). ...
tick  147  g3   n3 stops serving shard 63 (k0), which goes to g2
tick  152  g2   n3 has all of shard 63 (k0), and serves it from now on
tick  154  g3   client c1 sends put(k0, "1.2;") (request #2) to n3
tick  156  g3   client c1 gets its answer: put(k0, "1.2;") → refused, wrong group:
                shard 63 belongs to group 2 in configuration 2
tick  157  g2   client c1 sends put(k0, "1.2;") (request #2) to n3
tick  163  g2   n3 COMMITS entry 17: c1's put(k0, "1.2;"). ...
tick  166  g2   client c1 gets its answer: put(k0, "1.2;") → ok
```

g3 carried out the write in tick 137, but the answer got lost. So the client
asks again, and by now the shard is with g2. If only the keys and values had
moved, g2 would think that this is a new request, and do it a second time.
With an `append`, the text would then be there twice.

So the retry records are a part of the shard. They travel with it, and g2
sees: "request 2 of c1, that's done already", and just says ok.

### When can you switch a group off?

"When all of its shards are gone" sounds right. But there is a trap:

```
configuration 5:   g1 leaves, and sends its shards to g2 and g3. g2 saves the
                   last one and says "got it all", but this answer gets lost.
configuration 6:   g2 leaves too, and hands over everything to g3. It has
                   nothing left.
```

If you switch g2 off now, g1 asks again: "do you have it all?" Nobody answers.
g1 can't know that the shard has long moved on to g3. It keeps its copy, and
asks and asks. You will never hear that g1 can be switched off, too.

So two things must be true. The group has handed over everything. And nobody
can still have a question for it, because every other group is done with the
configurations that this group was a part of.

The shard controller can tell, because every group reports when it has
finished a configuration. You only have to wait for the last line:

```
$ quorum-cli leave 2
configuration 3
...
Group 2 has to hand over its shards now. Keep its nodes running until it is safe to shut them down.
  21 shards left to move
  8 shards left to move
Group 2 has handed over everything, and nobody needs it any more. It is SAFE TO SHUT DOWN now.
```

`quorum-cli status` says the same at any time.

### The last group can't leave

In part 1 it could. Then the shards belonged to nobody, which is fine as long
as there's no data. Now it would mean "throw everything away", so the
controller says no.

That's why the run with seed 31 in section 8 looks a little different today.
To repeat the runs of sections 8 and 9 exactly, go back to the code of that
time with `git checkout 0496055`.

### Groups that come back

Group 2 has left and was switched off. A year later it joins again, with new,
empty disks. It must not go through the old configurations again. In number 1
it owned 32 shards, and it would start to serve them, all empty!

So the first thing a new group asks the controller is: "How far was I?" There
it starts.

And what if a group has *not* left, still owns shards, and its nodes start
with empty disks? Then its data is gone. The worst answer would be a friendly
"no such key" to everything. So the group serves nothing, and its log says
"group 1 cannot start without any data at configuration 1, because it owns 32
shards there: is its data lost?"

### How a client finds a shard on the move

The newest configuration says where a shard *should* be. While the groups are
busy moving, it can still be with an earlier owner. So "wrong group" comes with
a hint: the configuration to go by for this shard.

```
client → g1    configuration 6 says that g1 has it
g1:            wrong group, it's on its way to me. Go by configuration 5
client → g3    configuration 5 says g3
g3:            wrong group, it's on its way to me. Go by configuration 4
client → g2    configuration 4 says g2
g2:            here is your answer
```

If nobody has it, it's on its way right now. The client waits a moment, and
starts again with the group that gets it.

If a group doesn't answer at all, there's no hint. Then the client asks the
controller how far that group has come.

### Snapshots know about moves

A node that restarts from a snapshot must still know that it has stopped
serving shard 61. So the snapshot of a group has, for every shard: what is
going on with it, its keys, its retry records, and the pieces that have
arrived so far.

What happens if you forget that? We tried. A stopped shard was served again
after a restart, and 299 of 300 simulated runs failed.

### How long is a shard away?

We let 64 clients read all the time, one for each shard, while a third group
joined. The table shows the slowest read of each shard. (Half of the shards
were faster than the first number, none was slower than the second.)

| All on one laptop | Little data | 1 MB in each shard |
|---|---|---|
| shards that moved | 60 ms, 79 ms | 0.2 s, 0.4 s |
| shards that stayed | 30 ms, 33 ms | 0.04 s, 0.12 s |

When nothing moves, the slowest read takes about 15 ms.

At first, a group sent four shards at the same time. That sounds faster, and
in total it was. But all four were away together, and they shared the same
disks and the same network. With 1 MB in each, half of the shards were away for
more than 0.8 seconds. One after the other, it's 0.2.

### How it's tested

**On real servers.** One test runs twelve programs. While clients append to
keys in all shards, a group joins, leaders are killed with SIGKILL in the
middle of the move, a group leaves, is switched off, loses its disks, and
comes back. At the end every append must be there exactly once.

**In the simulator.** Four clusters run together, with crashes, power cuts and
network splits, also between the groups. Two admins add and remove groups the
whole time. An operator does what you would do: as soon as the controller says
that a group is safe to shut down, it switches the group off for good, disks
and all. If the group joins again, it gets new, empty servers.

The referee watches two rules during every run:

- **Shard Ownership.** For every shard, at most one group serves it, and it's
  the one whose turn it is.
- **No Data Lost.** Whenever a group starts to serve a shard, it must have
  exactly the keys, values and retry records that the old owner had when it
  stopped. And there must always be a group that has all of it.

Then Porcupine looks at all answers that the clients got from all groups. Do
they fit *one* copy of the data that is never moved at all?

| Seeds | Crashes (power cuts) | Partitions | Configurations | Shards moved (with data) | Retries recognised by a new owner | Groups switched off | Operations checked | Violations |
|---|---|---|---|---|---|---|---|---|
| 1,000 (every push) | 27,032 (4,866) | 40,133 | 9,255 | 116,588 (13,625) | 547 | 652 | 374,048 | 0 |
| 20,000 (one run on a laptop) | 541,893 (95,248) | 804,247 | 184,486 | 2,284,098 (267,336) | 10,626 | 13,043 | 7,461,867 | 0 |

**Three planted bugs.** Each one breaks one of the promises from above:

| Bug | What it does | Caught by |
|---|---|---|
| (i) serve-after-handoff | the old owner goes on answering after it has stopped | Shard Ownership |
| (j) lose-retry-records | only the keys and values move | No Data Lost |
| (k) delete-too-early | the old owner deletes its copy as soon as it has sent the last piece | No Data Lost |

The first seed catches each of them. But is the referee only being fussy? No.
Without it, the clients' answers alone give away (i) in 25 of 40 runs, and (j)
in 6. With (k), a shard was gone for good in all 40.

**More bugs, just to be sure.** As before, we broke the code in other ways, ran
300 seeds, and threw the changes away again:

| The mistake | Seeds that failed |
|---|---|
| the copy is made first, and only then the old owner stops | 300 |
| the new owner starts with an empty shard | 300 |
| a stopped shard is served again after a restart | 299 |
| a retry is done again | 283 |
| a group goes straight to the newest configuration | 278 |
| a group reports "finished" while shards are still moving | 244 |
| writes are checked only when they arrive, not when their turn comes | 178 |
| a group that comes back goes through the old configurations again | 136 |
| reads are checked only when they arrive | 84 |
| a "wrong group" answer is remembered as the client's latest request | 70 |
| a restart forgets the pieces that have arrived | 5 |

Six other mistakes got past the simulator. Five of them did no harm, because
another check stops them, like a second lock on a door. The sixth is in the
list of finds below. Each of the six has a small test of its own that catches
it.

### Five small finds along the way

- **A test in which nothing happens passes.** In our first simulated runs there
  were so many crashes that hardly any shard with data ever moved. All green,
  and worth nothing. Now the test also counts what has happened, and fails if
  it wasn't enough.
- **A client that ran in circles.** g1 was far behind and said "ask g2". g2 was
  far ahead and said "ask g1". Both were right from where they stood, and the
  client went back and forth for ever. Now it remembers what each answer rules
  out: the shard can't be earlier than this, and not later than that. Every
  answer makes the rest smaller.
- **A mistake that only one run in 4,000 finds.** That's the trap with the lost
  "got it all" from above. Rare isn't the same as impossible, but a test that
  finds it so rarely is no protection. So there's one now that sets up exactly
  this situation, and finds it every time.
- **A follower can't say no.** A node that lags behind may not know yet that
  its group has got a shard, and sent clients away for nothing. Now only the
  leader refuses, and the other nodes send you to the leader. (So the `curl`
  line in section 9 needs a `-L` today, which makes it go there.)
- **Two tests that got in each other's way.** The simulator keeps all
  processors busy for minutes. Next to it, an old test with real servers got so
  slow that its cluster lost its leader, and the test failed, twice. The code
  was fine. Now that test needs far fewer trips to the disk, and in CI the
  simulator runs on machines of its own.

### What isn't there yet

- **A group that has joined but doesn't run** holds up all later moves. Nothing
  is lost, and all keys can be read and written, but new groups have to wait.
  So `quorum-cli join` first checks that the group is there.
- **Big shards are away for longer.** One could send most of a shard while it's
  still being served, and then only what has changed since.
- **Bigger shares for bigger machines.** Every group gets equally many shards.
- **Operations on several keys at once.** Two keys can be in two groups.

### Try it

```bash
scripts/shards.sh show-move
scripts/shards.sh kill-leader g3
scripts/shards.sh add g2
scripts/shards.sh cli query
scripts/shards.sh clean
```

In the simulator:

```bash
go run ./cmd/quorum-sim -data-groups 3 -seed 7 -ops 10
go run ./cmd/quorum-sim -data-groups 3 -seed 7 -check
go run ./cmd/quorum-sim -data-groups 3 -seed 2 -check -bugs serve-after-handoff
go run ./cmd/quorum-sim -data-groups 3 -seed 4 -check -bugs lose-retry-records
go run ./cmd/quorum-sim -data-groups 3 -seed 2 -check -bugs delete-too-early
go test -v -run 'Sharded|Mov|Group|PlantedBugs' ./sim
```

The first command is the run with the retry from above. The three with `-bugs`
fail on purpose: they are planted bugs (i), (j) and (k).
