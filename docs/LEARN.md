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
