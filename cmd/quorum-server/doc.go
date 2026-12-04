// Command quorum-server runs a single Quorum node.
//
// Today it is a single-server key-value store with a crash-safe write-ahead
// log; Raft replication comes later.
//
// Usage:
//
//	quorum-server [--data-dir data] [--addr :8080]
//
// API:
//
//	curl -X PUT -d blue localhost:8080/kv/color
//	curl localhost:8080/kv/color
//	curl -X DELETE localhost:8080/kv/color
package main
