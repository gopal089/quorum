package raft

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// fixedRand always returns the same offset (capped to the allowed range), so
// election timeouts in tests are exact.
type fixedRand struct{ v int }

func (r fixedRand) IntN(n int) int { return min(r.v, n-1) }

var fivePeers = []uint64{1, 2, 3, 4, 5}

// newTestNode returns node id in a 5-node cluster with an election timeout
// of exactly 10 ticks and a heartbeat every tick.
func newTestNode(t *testing.T, id uint64, hs HardState, entries ...Entry) *Node {
	t.Helper()
	n, err := NewNode(Config{
		ID: id, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1,
		Rand: fixedRand{0}, HardState: hs, Entries: entries,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	return n
}

// handle does the caller's job for one Ready and returns it.
func handle(n *Node) Ready {
	rd := n.Ready()
	n.Advance()
	return rd
}

func mustStep(t *testing.T, n *Node, m Message) {
	t.Helper()
	if err := n.Step(m); err != nil {
		t.Fatalf("Step(%v): %v", m, err)
	}
}

func tickN(n *Node, ticks int) {
	for range ticks {
		n.Tick()
	}
}

func voteReq(from, to, term, lastIndex, lastTerm uint64) Message {
	return Message{Type: MsgVote, From: from, To: to, Term: term, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
}

func voteResp(from, to, term uint64, granted bool) Message {
	return Message{Type: MsgVoteResp, From: from, To: to, Term: term, VoteGranted: granted}
}

func heartbeat(from, to, term uint64) Message {
	return Message{Type: MsgApp, From: from, To: to, Term: term}
}

// ents builds a log whose entry i+1 has term terms[i].
func ents(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: uint64(i + 1), Term: t}
	}
	return out
}

// becomeLeader runs n through an election in the next term and returns it
// as leader with an empty outbox.
func electLeader(t *testing.T, n *Node) {
	t.Helper()
	tickN(n, 10)
	handle(n)
	term := n.Status().Term
	for _, p := range []uint64{2, 3} {
		if p == n.id {
			p = 4
		}
		mustStep(t, n, voteResp(p, n.id, term, true))
	}
	if n.Status().Role != Leader {
		t.Fatalf("setup: n%d did not become leader: %+v", n.id, n.Status())
	}
	handle(n)
}

func TestRequestVoteRules(t *testing.T) {
	tests := []struct {
		name     string
		hs       HardState // the voter's saved state
		log      []Entry   // the voter's log
		req      Message   // from n2 to n1
		granted  bool
		wantTerm uint64 // voter's term afterwards (and in the response)
		wantVote uint64 // voter's vote afterwards
	}{
		{
			name: "grant: has not voted in this term",
			hs:   HardState{Term: 1}, req: voteReq(2, 1, 1, 0, 0),
			granted: true, wantTerm: 1, wantVote: 2,
		},
		{
			name: "grant: higher term, voter adopts it first",
			hs:   HardState{Term: 1, Vote: 3}, req: voteReq(2, 1, 3, 0, 0),
			granted: true, wantTerm: 3, wantVote: 2,
		},
		{
			name: "refuse: stale term",
			hs:   HardState{Term: 5}, req: voteReq(2, 1, 4, 0, 0),
			granted: false, wantTerm: 5, wantVote: None,
		},
		{
			name: "refuse: already voted for someone else this term",
			hs:   HardState{Term: 2, Vote: 3}, req: voteReq(2, 1, 2, 0, 0),
			granted: false, wantTerm: 2, wantVote: 3,
		},
		{
			name: "grant: the same candidate asks again (retry)",
			hs:   HardState{Term: 2, Vote: 2}, req: voteReq(2, 1, 2, 0, 0),
			granted: true, wantTerm: 2, wantVote: 2,
		},
		{
			name: "refuse: candidate's last entry has an older term",
			hs:   HardState{Term: 3}, log: ents(1, 3),
			req:     voteReq(2, 1, 3, 10, 2), // longer log, but older last term
			granted: false, wantTerm: 3, wantVote: None,
		},
		{
			name: "refuse: same last term but candidate's log is shorter",
			hs:   HardState{Term: 2}, log: ents(1, 2, 2),
			req:     voteReq(2, 1, 2, 2, 2),
			granted: false, wantTerm: 2, wantVote: None,
		},
		{
			name: "grant: logs are identical",
			hs:   HardState{Term: 2}, log: ents(1, 2, 2),
			req:     voteReq(2, 1, 2, 3, 2),
			granted: true, wantTerm: 2, wantVote: 2,
		},
		{
			name: "grant: candidate's last term is newer, even with a shorter log",
			hs:   HardState{Term: 3}, log: ents(1, 2, 2),
			req:     voteReq(2, 1, 3, 1, 3),
			granted: true, wantTerm: 3, wantVote: 2,
		},
		{
			name: "refuse on log, but still adopt the higher term",
			hs:   HardState{Term: 3, Vote: 1}, log: ents(3),
			req:     voteReq(2, 1, 4, 0, 0),
			granted: false, wantTerm: 4, wantVote: None,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, tc.hs, tc.log...)
			mustStep(t, n, tc.req)
			rd := handle(n)

			if len(rd.Messages) != 1 {
				t.Fatalf("got %d messages, want one response: %v", len(rd.Messages), rd.Messages)
			}
			resp := rd.Messages[0]
			if resp.Type != MsgVoteResp || resp.To != 2 || resp.Term != tc.wantTerm || resp.VoteGranted != tc.granted {
				t.Fatalf("response = %v, want RequestVoteResponse to n2 term=%d granted=%v",
					resp, tc.wantTerm, tc.granted)
			}
			st := n.Status()
			if st.Term != tc.wantTerm || st.Vote != tc.wantVote || st.Role != Follower {
				t.Fatalf("voter state = %+v, want follower term=%d vote=n%d", st, tc.wantTerm, tc.wantVote)
			}
			// The vote must reach stable storage in the same Ready as the
			// response, so the caller saves it before sending.
			if want := (HardState{Term: tc.wantTerm, Vote: tc.wantVote}); want != tc.hs && rd.HardState != want {
				t.Fatalf("Ready.HardState = %+v, want %+v saved with the response", rd.HardState, want)
			}
		})
	}
}

func TestCandidateAndLeaderRefuseOtherCandidatesInTheirTerm(t *testing.T) {
	cand := newTestNode(t, 1, HardState{})
	tickN(cand, 10)
	handle(cand)
	mustStep(t, cand, voteReq(2, 1, 1, 0, 0))
	if rd := handle(cand); !(len(rd.Messages) == 1 && !rd.Messages[0].VoteGranted) {
		t.Fatalf("candidate answered %v, want one refusal (it voted for itself)", rd.Messages)
	}

	lead := newTestNode(t, 1, HardState{})
	electLeader(t, lead)
	term := lead.Status().Term
	mustStep(t, lead, voteReq(5, 1, term, 0, 0))
	if rd := handle(lead); !(len(rd.Messages) == 1 && !rd.Messages[0].VoteGranted) {
		t.Fatalf("leader answered %v, want one refusal", rd.Messages)
	}
	if st := lead.Status(); st.Role != Leader || st.Term != term {
		t.Fatalf("leader changed after a same-term vote request: %+v", st)
	}
}

func TestElectionTimeoutStartsElection(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 4}, ents(2, 4)...)
	tickN(n, 9)
	if n.Status().Role != Follower || n.HasReady() {
		t.Fatalf("after 9 of 10 ticks: %+v, HasReady=%v; want a quiet follower", n.Status(), n.HasReady())
	}

	n.Tick()
	st := n.Status()
	if st.Role != Candidate || st.Term != 5 || st.Vote != 1 {
		t.Fatalf("after 10 ticks: %+v, want candidate in term 5 voting for itself", st)
	}
	rd := handle(n)
	if want := (HardState{Term: 5, Vote: 1}); rd.HardState != want {
		t.Fatalf("Ready.HardState = %+v, want %+v", rd.HardState, want)
	}
	if len(rd.Messages) != 4 {
		t.Fatalf("sent %d messages, want RequestVote to 4 peers: %v", len(rd.Messages), rd.Messages)
	}
	for i, m := range rd.Messages {
		want := voteReq(1, uint64(i+2), 5, 2, 4)
		if m.Type != want.Type || m.To != want.To || m.Term != want.Term ||
			m.LastLogIndex != want.LastLogIndex || m.LastLogTerm != want.LastLogTerm {
			t.Errorf("message %d = %v, want %v", i, m, want)
		}
	}
}

func TestElectionTimeoutIsRandomizedInRange(t *testing.T) {
	for _, offset := range []int{0, 4, 9, 50} {
		n, err := NewNode(Config{ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{offset}})
		if err != nil {
			t.Fatal(err)
		}
		want := 10 + min(offset, 9) // timeout is in [10, 20)
		tickN(n, want-1)
		if n.Status().Role != Follower {
			t.Fatalf("offset %d: became candidate before %d ticks", offset, want)
		}
		n.Tick()
		if n.Status().Role != Candidate {
			t.Fatalf("offset %d: still a follower after %d ticks", offset, want)
		}
	}
}

func TestCandidateNeedsMajority(t *testing.T) {
	n := newTestNode(t, 1, HardState{})
	tickN(n, 10)
	handle(n)

	steps := []struct {
		resp Message
		want Role
	}{
		{voteResp(2, 1, 1, false), Candidate}, // refusals don't count
		{voteResp(3, 1, 1, false), Candidate},
		{voteResp(4, 1, 1, true), Candidate}, // 2 of 5 (with itself)
		{voteResp(4, 1, 1, true), Candidate}, // duplicate: still 2
		{voteResp(5, 1, 1, true), Leader},    // 3 of 5: a majority
	}
	for i, s := range steps {
		mustStep(t, n, s.resp)
		if got := n.Status().Role; got != s.want {
			t.Fatalf("after response %d (%v): role %v, want %v", i, s.resp, got, s.want)
		}
	}

	// Figure 2: a new leader sends AppendEntries to everyone right away.
	// Section 8: it starts its term with a no-op entry, which that first
	// AppendEntries carries.
	rd := handle(n)
	if len(rd.Messages) != 4 {
		t.Fatalf("new leader sent %v, want 4 AppendEntries", rd.Messages)
	}
	for _, m := range rd.Messages {
		if m.Type != MsgApp || m.Term != 1 || len(m.Entries) != 1 || !m.Entries[0].IsNoop() {
			t.Fatalf("new leader sent %v, want AppendEntries in term 1 carrying the no-op", m)
		}
	}
	if len(rd.Entries) != 1 || rd.Entries[0].Index != 1 || rd.Entries[0].Term != 1 || !rd.Entries[0].IsNoop() {
		t.Fatalf("new leader's Ready.Entries = %v, want the no-op 1@1 to save", rd.Entries)
	}
	if st := n.Status(); st.Lead != 1 {
		t.Fatalf("leader's Lead = n%d, want itself", st.Lead)
	}
}

func TestSplitVoteStartsNewElection(t *testing.T) {
	n := newTestNode(t, 1, HardState{})
	tickN(n, 10)
	handle(n)
	mustStep(t, n, voteResp(2, 1, 1, true))
	mustStep(t, n, voteResp(3, 1, 1, false))

	tickN(n, 10) // no majority before the timeout
	st := n.Status()
	if st.Role != Candidate || st.Term != 2 || st.Vote != 1 {
		t.Fatalf("after a failed election: %+v, want candidate in term 2", st)
	}
	// Votes from term 1 must not carry over into term 2.
	mustStep(t, n, voteResp(4, 1, 2, true))
	if n.Status().Role != Candidate {
		t.Fatalf("won term 2 with only 2 votes; old votes were counted")
	}
}

func TestStaleVoteResponsesAreIgnored(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 2})
	tickN(n, 10) // candidate in term 3
	handle(n)
	mustStep(t, n, voteResp(2, 1, 2, true))
	mustStep(t, n, voteResp(3, 1, 2, true))
	if st := n.Status(); st.Role != Candidate || st.Term != 3 {
		t.Fatalf("stale votes changed the election: %+v", st)
	}
	if n.HasReady() {
		t.Fatalf("stale responses produced work: %+v", n.Ready())
	}
}

func TestCandidateStepsDownForLeaderOfSameTerm(t *testing.T) {
	n := newTestNode(t, 1, HardState{})
	tickN(n, 10)
	handle(n)
	mustStep(t, n, heartbeat(3, 1, 1))
	st := n.Status()
	if st.Role != Follower || st.Term != 1 || st.Lead != 3 || st.Vote != 1 {
		t.Fatalf("after heartbeat from n3: %+v, want follower of n3 in term 1, vote kept", st)
	}
	rd := handle(n)
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgAppResp || !rd.Messages[0].Success {
		t.Fatalf("reply = %v, want a successful AppendEntriesResponse", rd.Messages)
	}
}

func TestHigherTermMakesAnyNodeFollow(t *testing.T) {
	tests := []struct {
		name     string
		msg      Message
		wantLead uint64
	}{
		{"AppendEntries", heartbeat(3, 1, 9), 3},
		{"RequestVote", voteReq(3, 1, 9, 0, 0), None},
		{"RequestVoteResponse", voteResp(3, 1, 9, false), None},
		{"AppendEntriesResponse", Message{Type: MsgAppResp, From: 3, To: 1, Term: 9}, None},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, HardState{})
			electLeader(t, n)
			mustStep(t, n, tc.msg)
			st := n.Status()
			if st.Role != Follower || st.Term != 9 || st.Lead != tc.wantLead {
				t.Fatalf("leader after %s in term 9: %+v, want follower in term 9 with lead n%d",
					tc.name, st, tc.wantLead)
			}
			if tc.msg.Type != MsgVote && st.Vote != None {
				t.Fatalf("vote = n%d after moving to a new term, want none", st.Vote)
			}
		})
	}
}

func TestStaleAppendEntriesIsRefused(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 5})
	tickN(n, 5)
	mustStep(t, n, heartbeat(2, 1, 3))
	rd := handle(n)
	if len(rd.Messages) != 1 || rd.Messages[0].Success || rd.Messages[0].Term != 5 {
		t.Fatalf("reply = %v, want failure carrying term 5 so the old leader steps down", rd.Messages)
	}
	if st := n.Status(); st.Lead != None || st.Term != 5 {
		t.Fatalf("stale leader was accepted: %+v", st)
	}
	tickN(n, 5) // the stale heartbeat must not have reset the timer
	if n.Status().Role != Candidate {
		t.Fatal("stale heartbeat reset the election timer")
	}
}

func TestLeaderRefusesAppendEntriesFromSameTerm(t *testing.T) {
	n := newTestNode(t, 1, HardState{})
	electLeader(t, n)
	mustStep(t, n, heartbeat(2, 1, n.Status().Term))
	if st := n.Status(); st.Role != Leader {
		t.Fatalf("leader gave up for a same-term AppendEntries: %+v", st)
	}
	if rd := handle(n); len(rd.Messages) != 1 || rd.Messages[0].Success {
		t.Fatalf("reply = %v, want one refusal", rd.Messages)
	}
}

func TestLeaderSendsHeartbeats(t *testing.T) {
	n, err := NewNode(Config{ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 2, Rand: fixedRand{0}})
	if err != nil {
		t.Fatal(err)
	}
	electLeader(t, n)
	for round := range 3 {
		n.Tick()
		if n.HasReady() {
			t.Fatalf("round %d: heartbeat after 1 tick, want every 2", round)
		}
		n.Tick()
		rd := handle(n)
		if len(rd.Messages) != 4 || rd.Messages[0].Type != MsgApp {
			t.Fatalf("round %d: sent %v, want 4 heartbeats", round, rd.Messages)
		}
	}
}

func TestHeartbeatsKeepFollowerFromElection(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 1})
	for range 5 {
		tickN(n, 9)
		mustStep(t, n, heartbeat(2, 1, 1))
		handle(n)
	}
	if st := n.Status(); st.Role != Follower || st.Lead != 2 {
		t.Fatalf("follower with a live leader: %+v, want follower of n2", st)
	}
	tickN(n, 10) // the leader goes quiet
	if n.Status().Role != Candidate {
		t.Fatal("follower did not start an election once heartbeats stopped")
	}
}

func TestGrantingVoteResetsElectionTimer(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 1})
	tickN(n, 9)
	mustStep(t, n, voteReq(2, 1, 2, 0, 0))
	tickN(n, 9)
	if n.Status().Role != Follower {
		t.Fatal("follower started an election right after granting a vote")
	}
	n.Tick()
	if n.Status().Role != Candidate {
		t.Fatal("timer did not run out 10 ticks after the vote")
	}
}

func TestRestartedNodeKeepsItsVote(t *testing.T) {
	// Before the crash, n1 voted for n2 in term 3 and saved that.
	n := newTestNode(t, 1, HardState{Term: 3, Vote: 2})
	mustStep(t, n, voteReq(3, 1, 3, 0, 0))
	if rd := handle(n); rd.Messages[0].VoteGranted {
		t.Fatal("restarted node voted twice in term 3")
	}
	mustStep(t, n, voteReq(2, 1, 3, 0, 0))
	if rd := handle(n); !rd.Messages[0].VoteGranted {
		t.Fatal("restarted node refused the candidate it had already voted for")
	}
}

func TestSingleNodeClusterElectsItself(t *testing.T) {
	n, err := NewNode(Config{ID: 7, Peers: []uint64{7}, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{0}})
	if err != nil {
		t.Fatal(err)
	}
	tickN(n, 10)
	if st := n.Status(); st.Role != Leader || st.Term != 1 {
		t.Fatalf("single node: %+v, want leader of term 1", st)
	}
}

func TestReadyAndAdvance(t *testing.T) {
	n := newTestNode(t, 1, HardState{Term: 1})
	if n.HasReady() {
		t.Fatalf("restored node has work: %+v", n.Ready())
	}
	mustStep(t, n, voteReq(2, 1, 1, 0, 0))
	if !n.HasReady() {
		t.Fatal("HasReady = false after granting a vote")
	}

	first := n.Ready()
	mustStep(t, n, voteReq(2, 1, 1, 0, 0)) // a retry arrives before Advance
	second := n.Ready()
	if len(second.Messages) != 2 || second.HardState != (HardState{Term: 1, Vote: 2}) {
		t.Fatalf("second Ready = %+v, want both replies and the vote", second)
	}
	if len(first.Messages) != 1 {
		t.Fatalf("first Ready changed after the fact: %+v", first)
	}
	n.Advance()
	if n.HasReady() {
		t.Fatalf("work left after Advance: %+v", n.Ready())
	}

	// An unchanged HardState is not handed out again.
	mustStep(t, n, voteReq(2, 1, 1, 0, 0))
	if rd := handle(n); !rd.HardState.IsEmpty() || len(rd.Messages) != 1 {
		t.Fatalf("Ready = %+v, want only the reply", rd)
	}
	n.Advance() // a second Advance without Ready is harmless
}

func TestPropose(t *testing.T) {
	n := newTestNode(t, 1, HardState{})
	if err := n.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower Propose = %v, want ErrNotLeader", err)
	}

	electLeader(t, n)
	data := []byte("set color=blue")
	if err := n.Propose(data); err != nil {
		t.Fatal(err)
	}
	data[0] = 'X' // the caller reuses its buffer
	rd := handle(n)
	if len(rd.Entries) != 1 {
		t.Fatalf("Ready.Entries = %v, want the new entry", rd.Entries)
	}
	e := rd.Entries[0]
	// Index 1 is the leader's no-op, so the first client entry is index 2.
	if e.Index != 2 || e.Term != 1 || string(e.Data) != "set color=blue" {
		t.Fatalf("entry = %+v, want index 2, term 1, the original data", e)
	}
	for _, m := range rd.Messages {
		if m.Type != MsgApp || len(m.Entries) == 0 || m.Entries[len(m.Entries)-1].Index != 2 {
			t.Fatalf("Propose sent %v, want AppendEntries carrying entry 2", m)
		}
	}
	if rd := handle(n); len(rd.Entries) != 0 {
		t.Fatalf("saved entry handed out again: %v", rd.Entries)
	}
	if st := n.Status(); st.LastIndex != 2 || st.LastTerm != 1 || st.Commit != 0 {
		t.Fatalf("leader = %+v, want log ending at 2@1 and nothing committed yet", st)
	}
	if err := n.Propose(nil); !errors.Is(err, ErrEmptyProposal) {
		t.Fatalf("Propose(nil) = %v, want ErrEmptyProposal", err)
	}
}

func TestStepRejectsForeignMessages(t *testing.T) {
	n := newTestNode(t, 1, HardState{})
	for _, m := range []Message{
		{Type: MsgVote, From: 2, To: 3, Term: 1},   // addressed to someone else
		{Type: MsgVote, From: 9, To: 1, Term: 1},   // unknown sender
		{Type: MsgVote, From: 1, To: 1, Term: 1},   // from itself
		{Type: 99, From: 2, To: 1, Term: 1},        // unknown type
		{Type: MsgApp, From: None, To: 1, Term: 1}, // no sender
	} {
		if err := n.Step(m); err == nil {
			t.Errorf("Step(%v) = nil, want an error", m)
		}
	}
	if st := n.Status(); st.Term != 0 || n.HasReady() {
		t.Fatalf("rejected messages changed the node: %+v", st)
	}
}

func TestNewNodeValidatesConfig(t *testing.T) {
	valid := Config{ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{0}}
	tests := []struct {
		name   string
		change func(*Config)
	}{
		{"zero ID", func(c *Config) { c.ID = 0 }},
		{"ID not in peers", func(c *Config) { c.ID = 9 }},
		{"duplicate peer", func(c *Config) { c.Peers = []uint64{1, 2, 2} }},
		{"zero peer", func(c *Config) { c.Peers = []uint64{0, 1} }},
		{"no heartbeat", func(c *Config) { c.HeartbeatTick = 0 }},
		{"election not longer than heartbeat", func(c *Config) { c.ElectionTick = 1 }},
		{"no rand", func(c *Config) { c.Rand = nil }},
		{"vote for a stranger", func(c *Config) { c.HardState = HardState{Term: 1, Vote: 9} }},
		{"commit past the log", func(c *Config) { c.HardState = HardState{Term: 1, Commit: 1} }},
		{"term behind the log", func(c *Config) { c.Entries = ents(2) }},
		{"gap in the log", func(c *Config) {
			c.HardState.Term = 1
			c.Entries = []Entry{{Index: 1, Term: 1}, {Index: 3, Term: 1}}
		}},
		{"terms going down", func(c *Config) { c.HardState.Term = 2; c.Entries = ents(2, 1) }},
		{"applied past commit", func(c *Config) { c.Applied = 1 }},
	}
	if _, err := NewNode(valid); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	for _, tc := range tests {
		cfg := valid
		cfg.Peers = append([]uint64(nil), valid.Peers...)
		tc.change(&cfg)
		if _, err := NewNode(cfg); err == nil {
			t.Errorf("%s: NewNode succeeded, want an error", tc.name)
		}
	}
}

// TestPackageIsPure enforces the rule that raft never touches the network,
// the disk or the clock and never starts goroutines, so that the simulator
// can run it deterministically.
func TestPackageIsPure(t *testing.T) {
	forbidden := []string{"time", "os", "net", "sync", "math/rand", "math/rand/v2", "crypto/rand", "io", "syscall", "unsafe"}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			for _, bad := range forbidden {
				if path == bad || strings.HasPrefix(path, bad+"/") {
					t.Errorf("%s imports %q; raft must stay pure", name, path)
				}
			}
		}
		full, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(full, func(n ast.Node) bool {
			if g, ok := n.(*ast.GoStmt); ok {
				t.Errorf("%s: goroutine started at %v; raft must stay single-threaded", name, fset.Position(g.Pos()))
			}
			return true
		})
	}
}
