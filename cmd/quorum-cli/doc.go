// Command quorum-cli reads and writes keys in a Quorum cluster and shows
// the state of its nodes.
//
//	quorum-cli put color blue
//	quorum-cli get color
//	quorum-cli append color " and green"
//	quorum-cli delete color
//	quorum-cli status     # role, term, commit index, ... of every node
//	quorum-cli leader     # the leader's ID, handy in scripts
//
// It talks to the nodes listed in -servers (or $QUORUM_SERVERS), by default
// the five local nodes started by scripts/cluster.sh. It finds the leader
// by itself and retries through elections; retries are applied at most
// once.
package main
