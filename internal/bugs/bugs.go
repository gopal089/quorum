// Package bugs lists deliberately wrong behaviors ("planted bugs") that
// tests can switch on, to prove that the test suite catches each kind of
// mistake. A test suite that still passes with a planted bug is not testing
// what it claims to.
//
// Nothing in production switches these on. They are set only through
// test-facing configuration fields (raft.Config.Bugs,
// replica.Config.Bugs, sim.Config.Bugs), shard.NewControllerWithBugs,
// group.NewStateWithBugs and quorum-sim's -bugs flag, one instance at a
// time, so parallel tests never affect each other.
package bugs

import (
	"fmt"
	"strings"
)

// Set is a set of planted bugs. The zero Set is correct code.
type Set uint32

// The planted bugs.
const (
	// CommitOldTerm lets a leader commit an entry from an earlier term as
	// soon as a majority stores it, skipping the rule from Figure 8 of the
	// Raft paper.
	CommitOldTerm Set = 1 << iota
	// SkipPrevLogCheck makes a follower accept AppendEntries whenever it has
	// some entry at prevLogIndex, without checking that entry's term.
	SkipPrevLogCheck
	// DoubleVote lets a follower vote again in a term in which it already
	// voted for someone else.
	DoubleVote
	// SendBeforePersist sends a Ready's messages before saving its
	// HardState and entries.
	SendBeforePersist
	// StaleRead answers a GET on the leader straight from its memory,
	// without going through the log or ReadIndex.
	StaleRead
	// ReadWithoutHeartbeat serves ReadIndex reads without the heartbeat
	// round that confirms the node is still the leader.
	ReadWithoutHeartbeat
	// UnstableRebalance makes each node of the shard controller hand out
	// shards to the groups in an order of its own.
	UnstableRebalance
	// ServeUnowned makes a data group serve every key it is asked for,
	// without checking that it owns the key's shard.
	ServeUnowned
	// ServeAfterHandoff makes a data group go on serving a shard that it is
	// handing over, from its own copy, after the copy has been sent.
	ServeAfterHandoff
	// LoseRetryRecords makes a data group hand over only a shard's keys and
	// values, without what recognises retried requests.
	LoseRetryRecords
	// DeleteTooEarly makes a data group delete its copy of a shard as soon
	// as it has sent it, before the new owner says that it has saved it.
	DeleteTooEarly
)

var all = []struct {
	bug        Set
	name, what string
}{
	{CommitOldTerm, "commit-old-term", "commit entries from older terms by counting replicas (Figure 8)"},
	{SkipPrevLogCheck, "skip-prevlog-check", "accept AppendEntries without checking prevLogTerm"},
	{DoubleVote, "double-vote", "allow two votes in one term"},
	{SendBeforePersist, "send-before-persist", "send messages before persisting state"},
	{StaleRead, "stale-read", "serve GET from the leader's memory without the log"},
	{ReadWithoutHeartbeat, "read-without-heartbeat", "serve ReadIndex reads without a heartbeat round confirming leadership"},
	{UnstableRebalance, "unstable-rebalance", "rebalance shards in an order that differs from node to node, as a loop over a Go map does"},
	{ServeUnowned, "serve-unowned", "let a data group serve shards that belong to another group"},
	{ServeAfterHandoff, "serve-after-handoff", "let a data group go on serving a shard after handing it over"},
	{LoseRetryRecords, "lose-retry-records", "hand a shard over without what recognises retried requests"},
	{DeleteTooEarly, "delete-too-early", "delete a shard as soon as it is sent, before the new owner has saved it"},
}

// Has reports whether every bug in b is in s.
func (s Set) Has(b Set) bool { return b != 0 && s&b == b }

// String returns the names of the bugs in s, comma-separated, or "none".
func (s Set) String() string {
	var names []string
	for _, b := range all {
		if s.Has(b.bug) {
			names = append(names, b.name)
		}
	}
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ",")
}

// Describe explains each bug in s in a few words.
func (s Set) Describe() string {
	var out []string
	for _, b := range all {
		if s.Has(b.bug) {
			out = append(out, b.what)
		}
	}
	return strings.Join(out, "; ")
}

// All returns every planted bug, one per Set, in a fixed order.
func All() []Set {
	out := make([]Set, len(all))
	for i, b := range all {
		out[i] = b.bug
	}
	return out
}

// Parse reads a comma-separated list of bug names, as printed by String.
// An empty string or "none" is the empty Set.
func Parse(list string) (Set, error) {
	var s Set
	if list == "" || list == "none" {
		return 0, nil
	}
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		found := false
		for _, b := range all {
			if b.name == name {
				s |= b.bug
				found = true
			}
		}
		if !found {
			var known []string
			for _, b := range all {
				known = append(known, b.name)
			}
			return 0, fmt.Errorf("bugs: unknown bug %q (known: %s)", name, strings.Join(known, ", "))
		}
	}
	return s, nil
}
