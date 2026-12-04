// Command quorum-server runs one Quorum node.
//
// A node keeps its Raft log in -data-dir, talks to the other nodes over
// gRPC on -raft-addr, and serves clients over HTTP on -addr. Every write
// (and, for now, every read) goes through the Raft log, and is answered
// once a majority of the cluster has stored it and it has been applied.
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
package main
