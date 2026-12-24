// Package server wires one Quorum node together: raft, storage, transport,
// an HTTP API and a state machine. There are three kinds of nodes: a Server
// stores all keys of an unsharded cluster, a Controller is part of the shard
// controller, and a Group is part of a data group, which stores only the
// keys of the shards it owns.
package server
