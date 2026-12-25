// Package group is the state machine of a data group, one of the Raft
// clusters that a sharded Quorum divides its keys among. A State has a
// key-value store for each shard that the group stores, the configuration
// that the group is at, and the shards that are on their way from one group
// to another.
//
// The package also decides what the leader of a group does to get on: which
// configuration to ask the shard controller for (Follower), and what to tell
// the new owner of a shard (Handover). Like the state, these decisions are
// pure, so that the server and the simulator run the same ones.
package group
