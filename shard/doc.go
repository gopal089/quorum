// Package shard decides which group of servers stores which keys: keys are hashed into a fixed number of shards, and the shard controller, a state machine replicated with Raft, keeps numbered configurations that say which group owns each shard.
package shard
