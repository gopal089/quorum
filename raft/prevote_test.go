package raft

import (
	"testing"
)

// newClusterWith is newCluster with PreVote and CheckQuorum as given.
func newClusterWith(t *testing.T, size int, preVote, checkQuorum bool) *cluster {
	t.Helper()
	c := newCluster(t, size, 0)
	c.preVote, c.checkQuorum = preVote, checkQuorum
	for _, id := range c.ids {
		c.boot(id)
	}
	return c
}

// electPreVote ticks node id until its timer fires, then delivers the
// pre-votes and votes under allow, until it leads.
func (c *cluster) electPreVote(id uint64, allow func(Message) bool) {
	c.t.Helper()
	n := c.nodes[id]
	for range 5 {
		for n.Status().Role == Follower {
			n.Tick()
		}
		c.deliver(allow)
		if n.Status().Role == Leader {
			return
		}
	}
	c.t.Fatalf("n%d did not win an election: %+v", id, n.Status())
}

// TestIsolatedNodeDoesNotDisruptTheCluster: a follower cut off from the
// others keeps timing out. Without PreVote each timeout raises its term, and
// when it comes back its higher term forces the healthy leader to step down.
// With PreVote it never wins a pre-vote, so its term stays put, and coming
// back changes nothing.
func TestIsolatedNodeDoesNotDisruptTheCluster(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		c := newClusterWith(t, 3, preVote, false)
		if preVote {
			c.electPreVote(1, all)
		} else {
			c.elect(1, all)
		}
		c.propose(1, "x")
		c.deliver(all)
		term := c.nodes[1].Status().Term

		for range 60 { // n3 is cut off for six election timeouts
			c.nodes[1].Tick()
			c.nodes[2].Tick()
			c.nodes[3].Tick()
			c.deliver(among(1, 2))
		}
		isolatedTerm := c.nodes[3].Status().Term
		for range 5 { // the network heals
			c.tick(1, all)
		}
		after := c.nodes[1].Status()

		if preVote {
			if isolatedTerm != term {
				t.Errorf("PreVote: the isolated node moved from term %d to %d", term, isolatedTerm)
			}
			if after.Role != Leader || after.Term != term {
				t.Errorf("PreVote: after healing, n1 is %v in term %d; want still leader in term %d", after.Role, after.Term, term)
			}
			if st := c.nodes[3].Status(); st.Lead != 1 || st.Term != term {
				t.Errorf("PreVote: n3 rejoined as %+v; want a follower of n1 in term %d", st, term)
			}
		} else if isolatedTerm <= term || (after.Role == Leader && after.Term == term) {
			t.Errorf("without PreVote: isolated term %d, then n1 is %v in term %d; want the cluster's term disrupted",
				isolatedTerm, after.Role, after.Term)
		}
	}
}

func TestPreVoteRules(t *testing.T) {
	newNode := func() *Node {
		n, err := NewNode(Config{ID: 2, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1,
			Rand: fixedRand{5}, PreVote: true, HardState: HardState{Term: 3}, Entries: entriesFrom(1, 1, 3)})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	preVote := func(term, lastIndex, lastTerm uint64) Message {
		return Message{Type: MsgPreVote, From: 3, To: 2, Term: term, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
	}
	for _, tc := range []struct {
		name      string
		heardTick int // ticks since n2 heard from its leader; -1: never heard of one
		msg       Message
		grant     bool
		replyTerm uint64
	}{
		{"no leader, up-to-date log, next term", -1, preVote(4, 2, 3), true, 4},
		{"no leader, but log behind", -1, preVote(4, 1, 1), false, 3},
		{"no leader, but not a newer term", -1, preVote(3, 2, 3), false, 3},
		{"leader heard from just now", 0, preVote(4, 2, 3), false, 3},
		{"leader heard from 9 ticks ago", 9, preVote(4, 2, 3), false, 3},
		{"leader silent for an election timeout", 11, preVote(4, 2, 3), true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newNode()
			if tc.heardTick >= 0 {
				mustStep(t, n, app(1, 2, 3, 2, 3, 2))
				handle(n)
				tickN(n, tc.heardTick)
			}
			before := n.Status()
			mustStep(t, n, tc.msg)
			rd := handle(n)
			var resp *Message
			for i := range rd.Messages {
				if rd.Messages[i].Type == MsgPreVoteResp {
					resp = &rd.Messages[i]
				}
			}
			if resp == nil || resp.VoteGranted != tc.grant || resp.Term != tc.replyTerm {
				t.Fatalf("response %v, want granted=%v term=%d", resp, tc.grant, tc.replyTerm)
			}
			if after := n.Status(); after.Term != before.Term || after.Vote != before.Vote || !rd.HardState.IsEmpty() {
				t.Fatalf("a pre-vote changed the voter: %+v -> %+v", before, after)
			}
		})
	}
}

func TestPreCandidate(t *testing.T) {
	c := newClusterWith(t, 3, true, false)
	n := c.nodes[1]
	for n.Status().Role == Follower {
		n.Tick()
	}
	if st := n.Status(); st.Role != PreCandidate || st.Term != 0 || st.Vote != None {
		t.Fatalf("after its timer fired: %+v; want a pre-candidate still in term 0 with no vote", st)
	}
	// Nobody answers: it tries again later, still without raising its term.
	c.deliver(among(1))
	for range 25 {
		n.Tick()
	}
	if st := n.Status(); st.Term != 0 || st.Role != PreCandidate {
		t.Fatalf("after unanswered pre-votes: %+v", st)
	}
	// With answers, it wins the pre-vote, then the real election, in term 1.
	c.deliver(all)
	for range 25 {
		if n.Status().Role == Leader {
			break
		}
		c.tick(1, all)
	}
	if st := n.Status(); st.Role != Leader || st.Term != 1 {
		t.Fatalf("with answers: %+v; want leader of term 1", st)
	}

	// A pre-candidate that hears a newer term joins it.
	m := newTestNode(t, 2, HardState{Term: 1})
	m.preVote = true
	tickN(m, 10)
	handle(m)
	mustStep(t, m, Message{Type: MsgPreVoteResp, From: 3, To: 2, Term: 7})
	if st := m.Status(); st.Role != Follower || st.Term != 7 {
		t.Fatalf("after a refusal from term 7: %+v", st)
	}
}

// TestCheckQuorum: a leader cut off from the others steps down within two
// election timeouts; a leader that hears from a majority stays.
func TestCheckQuorum(t *testing.T) {
	c := newClusterWith(t, 3, false, true)
	c.elect(1, all)
	c.deliver(all)
	term := c.nodes[1].Status().Term
	for range 100 {
		c.tick(1, among(1, 2)) // n3 is gone, but n2 is a majority with n1
	}
	if st := c.nodes[1].Status(); st.Role != Leader {
		t.Fatalf("leader with a majority stepped down: %+v", st)
	}
	for tick := 1; tick <= 20; tick++ {
		c.tick(1, among(1))
		if st := c.nodes[1].Status(); st.Role != Leader {
			if st.Term != term || st.Lead != None {
				t.Fatalf("stepped down to %+v; want a follower of nobody in the same term %d", st, term)
			}
			return
		}
	}
	t.Fatal("a leader cut off from everyone was still leader after two election timeouts")
}
