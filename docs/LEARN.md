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
