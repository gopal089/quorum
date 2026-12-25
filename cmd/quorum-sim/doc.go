// Command quorum-sim runs a simulated Quorum cluster, clients included, and
// either prints the story of the run in plain English or, with -check,
// checks it and prints PASS or FAIL.
//
// The story shows who timed out, who voted for whom, who led each term,
// which client requests went into the log, how followers saved (or
// rejected, or deleted) entries, when entries were committed, network
// partitions, crashes and power cuts.
//
// -check runs the checks the test suite runs: Raft's safety properties,
// watched during the run, and linearizability of the clients' history,
// checked afterwards with Porcupine. If linearizability fails, Porcupine's
// interactive HTML view of the history is saved.
//
// Every run is determined by its flags, so the same seed always gives the
// same run:
//
//	go run ./cmd/quorum-sim -seed 42
//	go run ./cmd/quorum-sim -seed 42 -ops 20
//	go run ./cmd/quorum-sim -seed 7 -check
//	go run ./cmd/quorum-sim -seed 133 -check -bugs stale-read
//	go run ./cmd/quorum-sim -profile chaos -seed 3 -drop 0.3
//
// With -controller the cluster runs the shard controller instead of the
// key-value store: its clients add and remove groups, and the story shows
// each configuration it makes.
//
//	go run ./cmd/quorum-sim -controller -seed 31 -ops 14
//	go run ./cmd/quorum-sim -controller -seed 7 -check
//	go run ./cmd/quorum-sim -controller -seed 1 -check -bugs unstable-rebalance
//
// With -data-groups N it simulates a whole sharded Quorum: a shard
// controller and N data groups, each a cluster of its own. The story then
// says before every line which cluster it is about. It shows how groups join
// and leave, how shards move from one to another, and how clients find them.
// Steps by which shards without any data move are left out, unless -events
// is given.
//
//	go run ./cmd/quorum-sim -data-groups 3 -seed 64 -ops 10
//	go run ./cmd/quorum-sim -data-groups 3 -seed 7 -check
//	go run ./cmd/quorum-sim -data-groups 3 -seed 2 -check -bugs serve-after-handoff
//	go run ./cmd/quorum-sim -data-groups 3 -seed 4 -check -bugs lose-retry-records
//	go run ./cmd/quorum-sim -data-groups 3 -seed 2 -check -bugs delete-too-early
//
// -profile picks named settings (story, chaos, leader-churn, check,
// controller, sharded); any other flag overrides one setting. The tests
// print a quorum-sim command that replays any failing run. The exit status
// is 1 if the run broke anything.
package main
