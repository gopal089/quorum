package raft

import (
	"slices"
	"testing"
)

// Figure 8 of the Raft paper shows why a leader must not decide that an
// entry from an earlier term is committed just because a majority stores
// it. These tests replay the figure with real nodes. Every step is staged by
// choosing which messages get through, and the leader sends one entry per
// message so replication can be stopped between entries.
//
// The paper's terms are 2, 3 and 4; here every leader also appends its
// start-of-term no-op, so the terms come out as 1, 2 and 3, but the story
// is the same:
//
//	(a) S1 leads term 1 and copies entry 2 ("A", term 1) to S2 only.
//	(b) S1 crashes. S5 wins term 2 with votes from S3, S4 and itself, and
//	    writes its own entry 2 (term 2), but crashes before sending it.
//	(c) S1 restarts and wins term 3. It copies "A" to S3, so "A" is now on
//	    S1, S2 and S3: a majority. But "A" is from term 1, not term 3.
//	(d) If S1 crashes now, S5 can still win (its last entry, term 2, beats
//	    the term-1 logs of S3 and S4) and replace "A" everywhere. So in (c)
//	    "A" must NOT count as committed.
//	(e) If instead S1 first gets an entry from its own term 3 onto a
//	    majority, "A" is committed along with it, and S5 can never win.

// figure8UpToC plays steps (a) to (c) and returns the cluster in state (c).
func figure8UpToC(t *testing.T) *cluster {
	t.Helper()
	c := newCluster(t, 5, 1)

	// Everyone starts with entry 1 from term 1 (S1's no-op), committed.
	c.elect(1, all)
	c.tick(1, all)
	for _, id := range c.ids {
		if got := c.logTerms(id); !slices.Equal(got, []uint64{1}) {
			t.Fatalf("setup: S%d log = %v, want [1]", id, got)
		}
	}

	// (a) S1 copies "A" to S2 only.
	c.propose(1, "A")
	c.deliver(among(1, 2))
	checkLogs(t, c, "(a)", map[uint64][]uint64{1: {1, 1}, 2: {1, 1}, 3: {1}, 4: {1}, 5: {1}})

	// (b) S1 crashes; S5 wins term 2 with S3 and S4, then crashes before
	// its new entry leaves.
	c.crash(1)
	votesOnly := func(m Message) bool {
		return (m.Type == MsgVote || m.Type == MsgVoteResp) && among(5, 3, 4)(m)
	}
	c.elect(5, votesOnly)
	checkLogs(t, c, "(b)", map[uint64][]uint64{2: {1, 1}, 3: {1}, 4: {1}, 5: {1, 2}})
	c.crash(5)

	// (c) S1 restarts and wins term 3 with S2 and S3. It copies "A" (entry
	// 2) to S3, but once S3 has "A", the network loses everything that
	// would give S3 S1's term-3 entry (index 3). (Earlier probes carrying
	// index 3 still arrive: S3 rejects them because it lacks entry 2, which
	// is what makes S1 back up and send "A".)
	c.boot(1)
	noIndex3ToS3 := func(m Message) bool {
		if m.Type == MsgApp && m.To == 3 && len(c.disks[3].entries) >= 2 &&
			slices.ContainsFunc(m.Entries, func(e Entry) bool { return e.Index == 3 }) {
			return false
		}
		return among(1, 2, 3)(m)
	}
	c.elect(1, noIndex3ToS3)
	if st := c.nodes[1].Status(); st.Term != 3 {
		t.Fatalf("(c) S1 leads term %d, want 3", st.Term)
	}
	checkLogs(t, c, "(c)", map[uint64][]uint64{1: {1, 1, 3}, 2: {1, 1, 3}, 3: {1, 1}, 4: {1}, 5: {1, 2}})
	return c
}

// TestFigure8OldTermEntryIsNotCommittedByCounting checks step (c) and then
// plays step (d): the entry that sat on a majority gets replaced, which is
// only safe because nobody treated it as committed.
func TestFigure8OldTermEntryIsNotCommittedByCounting(t *testing.T) {
	c := figure8UpToC(t)

	// The heart of Figure 8: "A" is stored on S1, S2 and S3, a majority,
	// yet S1 must not commit it, because it is not from S1's current term.
	if got := c.nodes[1].Status().Commit; got != 1 {
		t.Fatalf("(c) S1 committed up to %d; entry 2 is from an older term and must not be committed by counting copies", got)
	}
	for _, id := range []uint64{1, 2, 3} {
		if len(c.applied[id]) > 1 {
			t.Fatalf("(c) S%d applied %v, want only entry 1", id, c.applied[id])
		}
	}

	// (d) S1 crashes. S5 restarts and, needing two elections, wins term 4
	// with S3 and S4: its last entry (term 2) is newer than theirs (term 1).
	c.crash(1)
	c.boot(5)
	c.elect(5, among(2, 3, 4, 5))
	c.tick(5, among(2, 3, 4, 5)) // pass on the commit index

	want := []uint64{1, 2, 4}
	checkLogs(t, c, "(d)", map[uint64][]uint64{2: want, 3: want, 4: want, 5: want})
	for _, id := range []uint64{2, 3, 4, 5} {
		for _, e := range c.applied[id] {
			if string(e.Data) == "A" {
				t.Fatalf("(d) S%d applied A, which was overwritten", id)
			}
		}
		if got := len(c.applied[id]); got != 3 {
			t.Fatalf("(d) S%d applied %d entries, want 3", id, got)
		}
	}
}

// TestFigure8CurrentTermEntryCommitsEarlierOnes plays step (e): once S1's
// own term-3 entry reaches a majority, "A" is committed with it and S5 can
// never become leader again.
func TestFigure8CurrentTermEntryCommitsEarlierOnes(t *testing.T) {
	c := figure8UpToC(t)

	// (e) S3 now also receives entry 3 (term 3).
	c.tick(1, among(1, 2, 3))
	if got := c.nodes[1].Status().Commit; got != 3 {
		t.Fatalf("(e) S1 commit = %d, want 3 once its term-3 entry is on a majority", got)
	}
	if a := c.applied[1]; len(a) != 3 || string(a[1].Data) != "A" {
		t.Fatalf("(e) S1 applied %v, want entry 2 (\"A\") committed together with entry 3", a)
	}

	// S1 crashes. S5 restarts but can never win: S2 and S3 have a newer
	// last entry (term 3) and refuse to vote for it.
	c.crash(1)
	c.boot(5)
	for range 4 {
		start := c.nodes[5].Status().Term
		for c.nodes[5].Status().Term == start {
			c.nodes[5].Tick()
		}
		c.deliver(among(2, 3, 4, 5))
		if c.nodes[5].Status().Role == Leader {
			t.Fatal("(e) S5 became leader and could erase the committed entry 2")
		}
	}

	// S2 can win, and it brings everyone, S5 included, to its log, which
	// keeps "A" at index 2.
	c.elect(2, among(2, 3, 4, 5))
	c.tick(2, among(2, 3, 4, 5))
	for _, id := range []uint64{2, 3, 4, 5} {
		got := c.disks[id].entries
		if len(got) < 3 || string(got[1].Data) != "A" || got[2].Term != 3 {
			t.Fatalf("(e) S%d log = %v, want A at index 2 and entry 3 from term 3", id, c.logTerms(id))
		}
	}
}

func checkLogs(t *testing.T, c *cluster, step string, want map[uint64][]uint64) {
	t.Helper()
	for id, terms := range want {
		if got := c.logTerms(id); !slices.Equal(got, terms) {
			t.Fatalf("%s S%d log terms = %v, want %v", step, id, got, terms)
		}
	}
}
