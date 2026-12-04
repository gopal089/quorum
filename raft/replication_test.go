package raft

import (
	"fmt"
	"slices"
	"testing"
)

func app(from, to, term, prevIndex, prevTerm, commit uint64, entries ...Entry) Message {
	return Message{Type: MsgApp, From: from, To: to, Term: term,
		PrevLogIndex: prevIndex, PrevLogTerm: prevTerm, LeaderCommit: commit, Entries: entries}
}

// entriesFrom builds entries starting at index first with the given terms.
func entriesFrom(first uint64, terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: first + uint64(i), Term: t, Data: []byte(fmt.Sprintf("e%d@%d", first+uint64(i), t))}
	}
	return out
}

func termsOf(es []Entry) []uint64 {
	out := make([]uint64, len(es))
	for i, e := range es {
		out[i] = e.Term
	}
	return out
}

// TestFollowerAppendEntries checks the AppendEntries receiver rules of
// Figure 2 one by one.
func TestFollowerAppendEntries(t *testing.T) {
	tests := []struct {
		name   string
		log    []uint64 // the follower's log, as terms of entries 1, 2, ...
		commit uint64   // the follower's commit index
		msg    Message  // from leader n2 in term 3, to n1

		success       bool
		wantIndex     uint64    // response Index
		wantConflict  [2]uint64 // ConflictIndex, ConflictTerm on failure
		wantLog       []uint64
		wantCommit    uint64
		wantSaveFirst uint64 // first index in Ready.Entries (0 = none)
	}{
		{
			name:    "heartbeat on an empty log",
			msg:     app(2, 1, 3, 0, 0, 0),
			success: true, wantIndex: 0,
		},
		{
			name:    "append to an empty log",
			msg:     app(2, 1, 3, 0, 0, 0, entriesFrom(1, 1, 3)...),
			success: true, wantIndex: 2, wantLog: []uint64{1, 3}, wantSaveFirst: 1,
		},
		{
			name: "rule 2: log too short for prevLogIndex",
			log:  []uint64{1}, msg: app(2, 1, 3, 3, 1, 0),
			success: false, wantIndex: 3, wantConflict: [2]uint64{2, 0}, wantLog: []uint64{1},
		},
		{
			name: "rule 2: entry at prevLogIndex has another term",
			log:  []uint64{1, 2, 2, 2}, msg: app(2, 1, 3, 4, 3, 0),
			success: false, wantIndex: 4, wantConflict: [2]uint64{2, 2}, wantLog: []uint64{1, 2, 2, 2},
		},
		{
			name: "rule 3: conflicting entries are deleted, then rule 4 appends",
			log:  []uint64{1, 2, 2, 2}, msg: app(2, 1, 3, 1, 1, 0, entriesFrom(2, 3)...),
			success: true, wantIndex: 2, wantLog: []uint64{1, 3}, wantSaveFirst: 2,
		},
		{
			name: "rule 4: only entries not already present are appended",
			log:  []uint64{1, 1}, msg: app(2, 1, 3, 0, 0, 0, entriesFrom(1, 1, 1, 3)...),
			success: true, wantIndex: 3, wantLog: []uint64{1, 1, 3}, wantSaveFirst: 3,
		},
		{
			name: "a late duplicate never deletes newer matching entries",
			log:  []uint64{1, 1, 3}, msg: app(2, 1, 3, 1, 1, 0, entriesFrom(2, 1)...),
			success: true, wantIndex: 2, wantLog: []uint64{1, 1, 3},
		},
		{
			name: "rule 5: commit follows leaderCommit",
			log:  []uint64{1, 1}, msg: app(2, 1, 3, 2, 1, 2),
			success: true, wantIndex: 2, wantLog: []uint64{1, 1}, wantCommit: 2,
		},
		{
			name: "rule 5: commit stops at the last entry this message proved",
			log:  []uint64{1, 1, 2}, msg: app(2, 1, 3, 1, 1, 9),
			success: true, wantIndex: 1, wantLog: []uint64{1, 1, 2}, wantCommit: 1,
		},
		{
			name: "commit never moves backwards",
			log:  []uint64{1, 1}, commit: 2, msg: app(2, 1, 3, 1, 1, 9),
			success: true, wantIndex: 1, wantLog: []uint64{1, 1}, wantCommit: 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, 1, HardState{Term: 3, Commit: tc.commit}, entriesFrom(1, tc.log...)...)
			mustStep(t, n, tc.msg)
			rd := handle(n)

			if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgAppResp {
				t.Fatalf("reply = %v, want one AppendEntriesResponse", rd.Messages)
			}
			r := rd.Messages[0]
			if r.Success != tc.success || r.Index != tc.wantIndex || r.Term != 3 {
				t.Fatalf("reply = %v, want success=%v index=%d term=3", r, tc.success, tc.wantIndex)
			}
			if !tc.success && [2]uint64{r.ConflictIndex, r.ConflictTerm} != tc.wantConflict {
				t.Fatalf("hint = index %d term %d, want index %d term %d",
					r.ConflictIndex, r.ConflictTerm, tc.wantConflict[0], tc.wantConflict[1])
			}
			if got := termsOf(n.log.entries); !slices.Equal(got, tc.wantLog) {
				t.Fatalf("log terms = %v, want %v", got, tc.wantLog)
			}
			if st := n.Status(); st.Commit != tc.wantCommit || st.Lead != 2 {
				t.Fatalf("status = %+v, want commit %d and leader n2", st, tc.wantCommit)
			}
			// Ready.Entries must start where the log changed, so the caller
			// overwrites exactly the replaced part of its saved log.
			var first uint64
			if len(rd.Entries) > 0 {
				first = rd.Entries[0].Index
			}
			if first != tc.wantSaveFirst {
				t.Fatalf("Ready.Entries = %v, want them to start at index %d", rd.Entries, tc.wantSaveFirst)
			}
		})
	}
}

// leaderWithLog returns node 1 as the leader of term hsTerm+1, whose log
// is the given terms followed by its own no-op, with an empty outbox.
func leaderWithLog(t *testing.T, hsTerm uint64, terms ...uint64) *Node {
	t.Helper()
	n := newTestNode(t, 1, HardState{Term: hsTerm}, entriesFrom(1, terms...)...)
	electLeader(t, n)
	return n
}

func reject(from, term, index, conflictIndex, conflictTerm uint64) Message {
	return Message{Type: MsgAppResp, From: from, To: 1, Term: term, Index: index,
		ConflictIndex: conflictIndex, ConflictTerm: conflictTerm}
}

func TestLeaderBacksUpUsingConflictHints(t *testing.T) {
	// The leader's log: terms 1 1 1 4 4 5 5 6 6 6, then its no-op from term 7.
	terms := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	tests := []struct {
		name     string
		resp     func(term uint64) Message
		wantNext uint64
	}{
		{"follower's log is too short", func(term uint64) Message { return reject(2, term, 10, 4, 0) }, 4},
		{"follower's conflicting term also in leader's log", func(term uint64) Message { return reject(2, term, 10, 7, 4) }, 6},
		{"follower's conflicting term not in leader's log", func(term uint64) Message { return reject(2, term, 10, 4, 3) }, 4},
		{"no hint at all moves back one", func(term uint64) Message { return reject(2, term, 10, 10, 0) }, 10},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := leaderWithLog(t, 6, terms...)
			term := n.Status().Term
			if got := n.prs[2].next; got != 11 {
				t.Fatalf("setup: nextIndex = %d, want 11", got)
			}
			mustStep(t, n, tc.resp(term))
			if got := n.prs[2].next; got != tc.wantNext {
				t.Fatalf("nextIndex = %d, want %d", got, tc.wantNext)
			}
			rd := handle(n)
			if len(rd.Messages) != 1 || rd.Messages[0].PrevLogIndex != tc.wantNext-1 {
				t.Fatalf("retry = %v, want AppendEntries with prevLogIndex %d", rd.Messages, tc.wantNext-1)
			}
		})
	}

	t.Run("stale rejection is ignored", func(t *testing.T) {
		n := leaderWithLog(t, 6, terms...)
		term := n.Status().Term
		mustStep(t, n, reject(2, term, 10, 4, 0)) // next: 11 -> 4
		handle(n)
		mustStep(t, n, reject(2, term, 10, 2, 0)) // answers the old probe at 10
		if got := n.prs[2].next; got != 4 {
			t.Fatalf("nextIndex = %d after a stale rejection, want it to stay 4", got)
		}
	})

	t.Run("never backs up below matchIndex", func(t *testing.T) {
		n := leaderWithLog(t, 6, terms...)
		term := n.Status().Term
		mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: term, Success: true, Index: 5})
		handle(n)
		n.prs[2].next = 9 // pretend we probed further ahead
		mustStep(t, n, reject(2, term, 8, 1, 0))
		if got := n.prs[2].next; got != 6 {
			t.Fatalf("nextIndex = %d, want 6 (matchIndex 5 + 1)", got)
		}
	})
}

func TestFastBackupSkipsWholeTerms(t *testing.T) {
	// n1 and n2 agree on entry 1, then each has 50 entries the other lacks:
	// n2's from term 2, n1's from term 3. Backing up one entry per round
	// trip would take 50 rejections. The hints should need about one.
	c := newCluster(t, 3, 0)
	common := []uint64{1}
	c.disks[1] = &testDisk{hs: HardState{Term: 3}, entries: entriesFrom(1, append(common, slices.Repeat([]uint64{3}, 50)...)...)}
	c.disks[2] = &testDisk{hs: HardState{Term: 2}, entries: entriesFrom(1, append(common, slices.Repeat([]uint64{2}, 50)...)...)}
	c.disks[3] = &testDisk{hs: HardState{Term: 1}, entries: entriesFrom(1, common...)}
	for _, id := range c.ids {
		c.boot(id)
	}
	c.elect(1, among(1, 3))

	rejections := 0
	c.nodes[1].Tick() // a heartbeat round reaches n2
	c.deliver(func(m Message) bool {
		if m.Type == MsgAppResp && m.From == 2 && !m.Success {
			rejections++
		}
		return true
	})
	if !slices.Equal(c.logTerms(2), c.logTerms(1)) {
		t.Fatalf("n2 log = %v, want n1's %v", c.logTerms(2), c.logTerms(1))
	}
	if rejections > 2 {
		t.Fatalf("n2 rejected %d times before catching up, want at most 2 with fast backup", rejections)
	}
}

func TestReplicateAndCommit(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.elect(1, all)
	for i := range 5 {
		c.propose(1, fmt.Sprintf("cmd-%d", i))
	}
	c.deliver(all)
	c.tick(1, all) // a heartbeat tells followers the new commit index

	want := c.applied[1]
	if len(want) != 6 || !want[0].IsNoop() || string(want[5].Data) != "cmd-4" {
		t.Fatalf("leader applied %v, want the no-op and 5 commands", want)
	}
	for _, id := range c.ids {
		got := c.applied[id]
		if len(got) != len(want) {
			t.Fatalf("n%d applied %d entries, want %d", id, len(got), len(want))
		}
		for i := range got {
			if got[i].Index != want[i].Index || got[i].Term != want[i].Term || string(got[i].Data) != string(want[i].Data) {
				t.Fatalf("n%d applied %+v at position %d, want %+v", id, got[i], i, want[i])
			}
		}
		if st := c.nodes[id].Status(); st.Commit != 6 || st.Applied != 6 {
			t.Fatalf("n%d status %+v, want commit and applied 6", id, st)
		}
	}
}

func TestCommitNeedsAMajority(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.elect(1, all)
	c.tick(1, all)
	c.propose(1, "x")
	c.deliver(among(1, 2)) // only one follower gets it: 2 of 5
	if got := c.nodes[1].Status().Commit; got != 1 {
		t.Fatalf("commit = %d with entry 2 on 2 of 5 nodes, want 1", got)
	}
	c.tick(1, among(1, 2, 3)) // now 3 of 5
	if got := c.nodes[1].Status().Commit; got != 2 {
		t.Fatalf("commit = %d with entry 2 on 3 of 5 nodes, want 2", got)
	}
}

func TestCrashedFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3, 4) // at most 4 entries per message
	c.elect(1, all)
	c.crash(3)
	for i := range 30 {
		c.propose(1, fmt.Sprintf("cmd-%d", i))
	}
	c.deliver(all)
	c.boot(3)
	for range 20 {
		c.tick(1, all)
	}
	if !slices.Equal(c.logTerms(3), c.logTerms(1)) {
		t.Fatalf("n3 log = %v, want n1's %v", c.logTerms(3), c.logTerms(1))
	}
	if got, want := len(c.applied[3]), len(c.applied[1]); got != want || want != 31 {
		t.Fatalf("n3 applied %d entries, n1 applied %d; want 31 each", got, want)
	}
}

func TestRestartReappliesCommittedEntries(t *testing.T) {
	saved := entriesFrom(1, 1, 1, 1)
	for _, tc := range []struct {
		applied   uint64
		wantFirst uint64
	}{{0, 1}, {1, 2}} {
		n, err := NewNode(Config{ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{0},
			HardState: HardState{Term: 1, Commit: 2}, Entries: saved, Applied: tc.applied})
		if err != nil {
			t.Fatal(err)
		}
		rd := handle(n)
		if len(rd.CommittedEntries) == 0 || rd.CommittedEntries[0].Index != tc.wantFirst ||
			rd.CommittedEntries[len(rd.CommittedEntries)-1].Index != 2 {
			t.Fatalf("Applied=%d: CommittedEntries = %v, want %d..2", tc.applied, rd.CommittedEntries, tc.wantFirst)
		}
		if len(rd.Entries) != 0 || !rd.HardState.IsEmpty() {
			t.Fatalf("restored state handed out again for saving: %+v", rd)
		}
		if n.HasReady() {
			t.Fatal("committed entries handed out twice")
		}
	}
}

func TestStaleAppendResponsesAreIgnored(t *testing.T) {
	n := leaderWithLog(t, 1, 1, 1)
	term := n.Status().Term
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: term, Success: true, Index: 3})
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: term, Success: true, Index: 1}) // late
	if got := n.prs[2].match; got != 3 {
		t.Fatalf("matchIndex = %d after a late response, want it to stay 3", got)
	}
	mustStep(t, n, Message{Type: MsgAppResp, From: 3, To: 1, Term: term - 1, Success: true, Index: 3}) // old term
	if got := n.prs[3].match; got != 0 {
		t.Fatalf("matchIndex = %d from an old-term response, want 0", got)
	}
}
