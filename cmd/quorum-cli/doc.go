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
//
// For a sharded Quorum, which divides the keys over several clusters, list
// the shard controller's nodes in -controllers (or $QUORUM_CONTROLLERS)
// instead. Then the commands above, except leader, work on the whole of it,
// and there are three more:
//
//	quorum-cli join 1=http://a1:80,http://a2:80 2=http://b1:80,http://b2:80   # add data groups
//	quorum-cli leave 2                                                        # remove one
//	quorum-cli query                                                          # who owns which shards
//
// The groups of the first join store everything. Data cannot move to another
// group yet, so later joins and leaves make new configurations, but groups
// and clients stay on the first one.
package main
