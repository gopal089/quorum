package raft

import (
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
)

// These tests prove each planted-bug switch really changes the behavior it
// names. The suite-level tests in sim/ then prove the checks catch it.

func nodeWithBugs(t *testing.T, b bugs.Set, hs HardState, entries ...Entry) *Node {
	t.Helper()
	n, err := NewNode(Config{ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1,
		Rand: fixedRand{0}, HardState: hs, Entries: entries, Bugs: b})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestPlantedDoubleVote(t *testing.T) {
	for _, tc := range []struct {
		bugs    bugs.Set
		granted bool
	}{{0, false}, {bugs.DoubleVote, true}} {
		n := nodeWithBugs(t, tc.bugs, HardState{Term: 2, Vote: 3})
		mustStep(t, n, voteReq(2, 1, 2, 0, 0))
		if rd := handle(n); rd.Messages[0].VoteGranted != tc.granted {
			t.Fatalf("bugs=%v: second vote in term 2 granted=%v, want %v", tc.bugs, rd.Messages[0].VoteGranted, tc.granted)
		}
	}
}

func TestPlantedSkipPrevLogCheck(t *testing.T) {
	for _, tc := range []struct {
		bugs    bugs.Set
		success bool
	}{{0, false}, {bugs.SkipPrevLogCheck, true}} {
		n := nodeWithBugs(t, tc.bugs, HardState{Term: 3}, entriesFrom(1, 1, 2)...)
		// The leader's entry 2 is from term 3; this follower's is from term 2.
		mustStep(t, n, app(2, 1, 3, 2, 3, 0, entriesFrom(3, 3)...))
		if rd := handle(n); rd.Messages[0].Success != tc.success {
			t.Fatalf("bugs=%v: AppendEntries with a mismatched prevLogTerm success=%v, want %v",
				tc.bugs, rd.Messages[0].Success, tc.success)
		}
	}
}

func TestPlantedCommitOldTerm(t *testing.T) {
	for _, tc := range []struct {
		bugs       bugs.Set
		wantCommit uint64
	}{{0, 0}, {bugs.CommitOldTerm, 2}} {
		// A leader of term 2 whose entries 1-2 are from term 1 and whose
		// no-op (entry 3) has not reached anyone yet.
		n := nodeWithBugs(t, tc.bugs, HardState{Term: 1}, entriesFrom(1, 1, 1)...)
		electLeader(t, n)
		term := n.Status().Term
		for _, from := range []uint64{2, 3} { // entries 1-2 are now on a majority
			mustStep(t, n, Message{Type: MsgAppResp, From: from, To: 1, Term: term, Success: true, Index: 2})
		}
		if got := n.Status().Commit; got != tc.wantCommit {
			t.Fatalf("bugs=%v: commit = %d, want %d", tc.bugs, got, tc.wantCommit)
		}
	}
}
