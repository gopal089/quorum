package raft

import (
	"errors"
	"slices"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
)

func TestReadIndexConfirmsLeadershipWithAMajority(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.elect(1, all)
	c.propose(1, "x")
	c.deliver(all)
	if err := c.nodes[2].ReadIndex(1); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex on a follower = %v, want ErrNotLeader", err)
	}

	// With every follower cut off, the read point cannot be confirmed.
	if err := c.nodes[1].ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	c.deliver(among(1))
	if len(c.reads[1]) != 0 {
		t.Fatalf("read confirmed without hearing from a majority: %v", c.reads[1])
	}
	// One follower answering the next heartbeat makes a majority of three.
	c.tick(1, among(1, 2))
	if want := []ReadState{{ID: 7, Index: 2}}; !slices.Equal(c.reads[1], want) {
		t.Fatalf("read states %v, want %v", c.reads[1], want)
	}
}

func TestReadIndexWaitsForACommitInTheLeadersTerm(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 1}, entriesFrom(1, 1, 1)...)
	electLeader(t, n) // term 2; its no-op (entry 3) is not committed yet
	if err := n.ReadIndex(9); err != nil {
		t.Fatal(err)
	}
	// The heartbeats answered so far carry no read round: nothing is ready.
	for _, p := range []uint64{2, 3} {
		mustStep(t, n, Message{Type: MsgAppResp, From: p, To: 1, Term: 2, Success: true, Index: 2})
	}
	if rd := handle(n); len(rd.ReadStates) != 0 {
		t.Fatalf("read ready before the leader committed in its own term: %v", rd.ReadStates)
	}
	// The no-op commits on n1, n2 and n3 (a majority of five); that starts
	// the read's heartbeat round (Context 1).
	for _, p := range []uint64{2, 3} {
		mustStep(t, n, Message{Type: MsgAppResp, From: p, To: 1, Term: 2, Success: true, Index: 3})
	}
	rd := handle(n)
	if n.Status().Commit != 3 || len(rd.ReadStates) != 0 {
		t.Fatalf("commit %d, read states %v", n.Status().Commit, rd.ReadStates)
	}
	if !slices.ContainsFunc(rd.Messages, func(m Message) bool { return m.Type == MsgApp && m.Context == 1 }) {
		t.Fatalf("no heartbeat round for the read in %v", rd.Messages)
	}
	mustStep(t, n, Message{Type: MsgAppResp, From: 4, To: 1, Term: 2, Success: true, Index: 3, Context: 1})
	if rd := handle(n); len(rd.ReadStates) != 0 {
		t.Fatalf("read ready with only two of five confirming: %v", rd.ReadStates)
	}
	mustStep(t, n, Message{Type: MsgAppResp, From: 5, To: 1, Term: 2, Success: false, Index: 3, Context: 1})
	if rd := handle(n); !slices.Equal(rd.ReadStates, []ReadState{{ID: 9, Index: 3}}) {
		t.Fatalf("read states %v, want [{9 3}]", rd.ReadStates)
	}
}

func TestReadIndexDroppedWhenLeadershipIsLost(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.elect(1, all)
	c.deliver(all)
	if err := c.nodes[1].ReadIndex(5); err != nil {
		t.Fatal(err)
	}
	// Before any follower answers, a newer leader shows up.
	mustStep(t, c.nodes[1], heartbeat(2, 1, 9))
	c.deliver(all)
	if len(c.reads[1]) != 0 {
		t.Fatalf("a read was confirmed by a node that lost its leadership: %v", c.reads[1])
	}
}

func TestReadIndexSingleNodeAndPlantedBug(t *testing.T) {
	n, err := NewNode(Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{0}})
	if err != nil {
		t.Fatal(err)
	}
	tickN(n, 10)
	handle(n)
	if err := n.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	if rd := handle(n); len(rd.ReadStates) != 1 || rd.ReadStates[0].Index != 1 {
		t.Fatalf("one-node cluster: read states %v, want one at the no-op", rd.ReadStates)
	}

	// Planted bug (f): an isolated leader serves the read with no heartbeat round.
	c := newCluster(t, 3, 0)
	c.elect(1, all)
	c.deliver(all)
	c.nodes[1].bugs = bugs.ReadWithoutHeartbeat
	if err := c.nodes[1].ReadIndex(2); err != nil {
		t.Fatal(err)
	}
	c.deliver(among(1))
	if len(c.reads[1]) != 1 {
		t.Fatalf("with bug (f) the read should be ready at once, got %v", c.reads[1])
	}
}

func TestFollowersEchoTheReadContext(t *testing.T) {
	n := newTestNode(t, 2, HardState{Term: 1})
	m := heartbeat(1, 2, 1)
	m.Context = 42
	mustStep(t, n, m)
	if rd := handle(n); len(rd.Messages) != 1 || rd.Messages[0].Context != 42 {
		t.Fatalf("response %v, want Context 42", rd.Messages)
	}
}
