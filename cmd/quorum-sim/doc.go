// Command quorum-sim runs a simulated Raft cluster and prints, in plain
// English, the story of the run: who timed out, who voted for whom, who
// became leader in which term, which client writes went into the log, how
// followers saved (or rejected, or deleted) entries, when entries were
// committed, and what happened when nodes crashed.
//
// Every run is determined by its flags, so the same seed always prints the
// same story:
//
//	go run ./cmd/quorum-sim -seed 42
//	go run ./cmd/quorum-sim -seed 42 -writes 20
//	go run ./cmd/quorum-sim -seed 7 -drop 0.3 -crash-rate 0.02 -ticks 500
//
// The safety tests print a quorum-sim command that replays any failing run.
// The exit status is 1 if a safety violation is found.
package main
