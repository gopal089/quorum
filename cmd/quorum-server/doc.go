// Command quorum-server runs one Quorum node.
//
// A node keeps its Raft log in -data-dir, talks to the other nodes over
// gRPC on -raft-addr, and serves clients over HTTP on -addr. Every write
// goes through the Raft log, and is answered once a majority of the cluster
// has stored it and it has been applied. Reads are answered by the leader,
// after a majority has confirmed that it still is the leader.
//
// A five-node cluster on one machine (scripts/cluster.sh does this):
//
//	quorum-server -id 1 -data-dir data1 -addr 127.0.0.1:8081 \
//	    -peers 1=127.0.0.1:9081,2=127.0.0.1:9082,3=127.0.0.1:9083,4=127.0.0.1:9084,5=127.0.0.1:9085 \
//	    -client-urls 1=http://127.0.0.1:8081,2=http://127.0.0.1:8082,...
//
// Without -peers, the node is a cluster of one.
//
// API (send it to any node; followers redirect to the leader):
//
//	curl -L -X PUT -d blue localhost:8081/kv/color
//	curl -L localhost:8081/kv/color
//	curl -L -X POST -d ' and green' localhost:8081/kv/color   # append
//	curl -L -X DELETE localhost:8081/kv/color
//	curl localhost:8081/status
//
// # Several clusters: a sharded Quorum
//
// To store more than one cluster can, the keys are divided over several
// clusters, called data groups. One more cluster, the shard controller,
// decides which group stores which keys. All of them run this program, with
// one flag more (scripts/shards.sh starts a controller and two groups):
//
//	quorum-server -controller ...                          # a node of the shard controller
//	quorum-server -group 1 -controllers http://...,... ... # a node of data group 1
//
// A group starts to serve once it has been added with "quorum-cli join". It
// has the same API as above, but answers "421 wrong group" for a key that
// another group stores. quorum-cli and the client library know where to go.
//
// When a group joins or leaves, shards of the keys move from one group to
// another, while clients go on reading and writing. The groups do that among
// themselves: their leaders ask the shard controller for new configurations
// all the time. A group that leaves has to keep running until "quorum-cli
// leave" or "quorum-cli status" says that it is safe to shut it down.
package main
