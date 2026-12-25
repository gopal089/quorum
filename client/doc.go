// Package client is the Go client library: Client talks to one Quorum
// cluster, Sharded to a sharded Quorum, whose data groups each store some of
// the keys, and Controller to the shard controller that decides which. Peer
// is for the groups themselves, which hand shards over to one another.
package client
