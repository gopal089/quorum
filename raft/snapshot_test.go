package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

func TestLogWithSnapshot(t *testing.T) {
	l, err := newRaftLog(Snapshot{Index: 5, Term: 2}, entriesFrom(6, 2, 3, 3))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		i          uint64
		term       uint64
		compacted  bool
		matchesOwn bool
	}{
		{0, 0, true, false},
		{4, 0, true, false},
		{5, 2, false, true}, // the snapshot's own last entry
		{6, 2, false, true},
		{8, 3, false, true},
		{9, 0, false, false},
	} {
		if got := l.term(tc.i); got != tc.term {
			t.Errorf("term(%d) = %d, want %d", tc.i, got, tc.term)
		}
		if got := l.compacted(tc.i); got != tc.compacted {
			t.Errorf("compacted(%d) = %v, want %v", tc.i, got, tc.compacted)
		}
		if got := l.matchTerm(tc.i, tc.term); got != tc.matchesOwn {
			t.Errorf("matchTerm(%d, %d) = %v, want %v", tc.i, tc.term, got, tc.matchesOwn)
		}
	}
	if l.lastIndex() != 8 || l.lastTerm() != 3 {
		t.Errorf("last = %d@%d, want 8@3", l.lastIndex(), l.lastTerm())
	}
	if got := termsOf(l.slice(3, 7)); !slices.Equal(got, []uint64{2, 3}) {
		t.Errorf("slice(3, 7) = %v, want entries 6-7 (terms 2 3)", got)
	}
	if got := l.firstIndexOfTerm(6, 2); got != 6 {
		t.Errorf("firstIndexOfTerm(6, 2) = %d, want 6: nothing before the snapshot is known", got)
	}
	if got := l.lastIndexOfTerm(2); got != 6 {
		t.Errorf("lastIndexOfTerm(2) = %d, want 6", got)
	}

	l.compact(7)
	if l.offset != 7 || l.offsetTerm != 3 || len(l.entries) != 1 || l.entries[0].Index != 8 {
		t.Fatalf("after compact(7): offset %d@%d, entries %v", l.offset, l.offsetTerm, l.entries)
	}

	for _, bad := range [][]Entry{entriesFrom(5, 2), entriesFrom(7, 2), entriesFrom(6, 1)} {
		if _, err := newRaftLog(Snapshot{Index: 5, Term: 2}, bad); err == nil {
			t.Errorf("newRaftLog accepted entries %v after a snapshot at 5@2", bad)
		}
	}
}

func TestCompact(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.elect(1, all)
	for i := range 10 {
		c.propose(1, fmt.Sprintf("cmd-%d", i))
	}
	c.deliver(all)
	n := c.nodes[1]
	if st := n.Status(); st.Applied != 11 || st.LastIndex != 11 {
		t.Fatalf("setup: %+v", st)
	}
	if _, err := n.Compact(12, nil); err == nil {
		t.Error("Compact past the applied index succeeded")
	}
	snap := c.compact(1)
	if snap.Index != 11 || snap.Term != 1 {
		t.Fatalf("snapshot = %d@%d, want 11@1", snap.Index, snap.Term)
	}
	if st := n.Status(); st.SnapshotIndex != 11 || st.LastIndex != 11 || len(n.log.entries) != 0 {
		t.Fatalf("after compacting: %+v with %d entries in memory", st, len(n.log.entries))
	}
	if _, err := n.Compact(11, nil); !errors.Is(err, ErrCompacted) {
		t.Errorf("compacting again = %v, want ErrCompacted", err)
	}
	// The log keeps working after compaction.
	c.propose(1, "after")
	c.deliver(all)
	if st := n.Status(); st.Commit != 12 || st.LastIndex != 12 {
		t.Fatalf("after one more write: %+v", st)
	}
}

// TestFollowerCatchesUpFromSnapshot: a follower that was down while the
// leader compacted its log gets the snapshot, then the entries after it.
func TestFollowerCatchesUpFromSnapshot(t *testing.T) {
	c := newCluster(t, 3, 4)
	c.elect(1, all)
	c.crash(3)
	for i := range 30 {
		c.propose(1, fmt.Sprintf("cmd-%d", i))
	}
	c.deliver(all)
	snap := c.compact(1)
	c.compact(2)
	for i := range 5 {
		c.propose(1, fmt.Sprintf("late-%d", i))
	}
	c.deliver(all)

	c.boot(3)
	var snaps int
	countSnaps := func(m Message) bool {
		if m.Type == MsgSnap && m.To == 3 {
			snaps++
		}
		return true
	}
	for range 30 {
		c.tick(1, countSnaps)
	}
	if snaps != 1 {
		t.Errorf("the leader sent %d snapshots to n3, want 1", snaps)
	}
	if c.snapshots[3].Index != snap.Index || string(c.snapshots[3].Data) != string(snap.Data) {
		t.Fatalf("n3 restored from snapshot %d (%q), want %d (%q)",
			c.snapshots[3].Index, c.snapshots[3].Data, snap.Index, snap.Data)
	}
	if !slices.Equal(c.logTerms(3), c.logTerms(1)) || c.disks[3].snap.Index != snap.Index {
		t.Fatalf("n3 saved snapshot %d and log %v, want %d and n1's %v",
			c.disks[3].snap.Index, c.logTerms(3), snap.Index, c.logTerms(1))
	}
	if got := c.applied[3]; len(got) != 5 || got[0].Index != snap.Index+1 {
		t.Fatalf("n3 applied %v after the snapshot, want the 5 entries after %d", got, snap.Index)
	}
	st := c.nodes[3].Status()
	if st.Commit != 36 || st.Applied != 36 || st.SnapshotIndex != snap.Index {
		t.Fatalf("n3 status %+v", st)
	}

	// And it comes back from its own disk: snapshot, then the log after it.
	c.crash(3)
	c.boot(3)
	if st := c.nodes[3].Status(); st.SnapshotIndex != snap.Index || st.LastIndex != 36 || st.Applied != snap.Index {
		t.Fatalf("n3 after a restart: %+v", st)
	}
}

// TestSnapshotLostIsResent: while a snapshot is on its way the follower
// gets heartbeats; if it never arrives, the leader sends it again after an
// election timeout.
func TestSnapshotLostIsResent(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.elect(1, all)
	c.crash(3)
	for i := range 5 {
		c.propose(1, fmt.Sprintf("cmd-%d", i))
	}
	c.deliver(all)
	c.compact(1)
	c.boot(3)

	var sent []int
	for tick := range 25 {
		c.tick(1, func(m Message) bool {
			if m.To == 3 && m.Type == MsgSnap {
				sent = append(sent, tick)
				return false // lost
			}
			return true
		})
		if c.nodes[3].Status().Role != Follower {
			t.Fatalf("tick %d: n3 started an election while waiting for a snapshot", tick)
		}
	}
	if len(sent) < 2 || sent[1]-sent[0] < 10 {
		t.Fatalf("snapshot sent at ticks %v; want it resent, but no sooner than an election timeout (10 ticks) apart", sent)
	}
	c.tick(1, all) // let one through eventually
	for range 15 {
		c.tick(1, all)
	}
	if st := c.nodes[3].Status(); st.Commit != c.nodes[1].Status().Commit {
		t.Fatalf("n3 never caught up: %+v", st)
	}
}

// TestInstallSnapshotReceiverRules checks Figure 13's receiver rules on a
// single follower.
func TestInstallSnapshotReceiverRules(t *testing.T) {
	snap := Snapshot{Index: 5, Term: 2, Data: []byte("state")}
	msg := func(term uint64) Message {
		return Message{Type: MsgSnap, From: 1, To: 2, Term: term, Snapshot: snap}
	}
	t.Run("rule 1: stale term is refused", func(t *testing.T) {
		n := newTestNode(t, 2, HardState{Term: 3})
		mustStep(t, n, msg(2))
		rd := handle(n)
		if !rd.Snapshot.IsEmpty() || len(rd.Messages) != 1 || rd.Messages[0].Success || rd.Messages[0].Term != 3 {
			t.Fatalf("ready %+v", rd)
		}
	})
	t.Run("rule 6: matching entries after the snapshot are kept", func(t *testing.T) {
		n := newTestNode(t, 2, HardState{Term: 2}, entriesFrom(1, 1, 1, 2, 2, 2, 2, 2)...)
		mustStep(t, n, msg(2))
		rd := handle(n)
		if rd.Snapshot.Index != 5 || len(rd.CommittedEntries) != 0 {
			t.Fatalf("ready %+v", rd)
		}
		if st := n.Status(); st.SnapshotIndex != 5 || st.LastIndex != 7 || st.Commit != 5 || st.Applied != 5 {
			t.Fatalf("status %+v, want snapshot 5, entries 6-7 kept, commit and applied 5", st)
		}
		if r := rd.Messages[0]; !r.Success || r.Index != 5 {
			t.Fatalf("response %v", r)
		}
	})
	t.Run("rule 7: a conflicting log is discarded", func(t *testing.T) {
		n := newTestNode(t, 2, HardState{Term: 2}, entriesFrom(1, 1, 1, 1, 1, 1, 1)...)
		mustStep(t, n, msg(2))
		handle(n)
		if st := n.Status(); st.SnapshotIndex != 5 || st.LastIndex != 5 || st.LastTerm != 2 {
			t.Fatalf("status %+v, want only the snapshot left", st)
		}
	})
	t.Run("a snapshot of what is already committed is acknowledged", func(t *testing.T) {
		n := newTestNode(t, 2, HardState{Term: 2, Commit: 6}, entriesFrom(1, 1, 1, 2, 2, 2, 2)...)
		mustStep(t, n, msg(2))
		rd := handle(n)
		if !rd.Snapshot.IsEmpty() || !rd.Messages[0].Success || rd.Messages[0].Index != 6 {
			t.Fatalf("ready %+v", rd)
		}
	})
	t.Run("AppendEntries below the snapshot is acknowledged up to commit", func(t *testing.T) {
		n := newTestNode(t, 2, HardState{Term: 2})
		mustStep(t, n, msg(2))
		handle(n)
		mustStep(t, n, app(1, 2, 2, 3, 1, 5, entriesFrom(4, 2, 2)...))
		rd := handle(n)
		if r := rd.Messages[0]; !r.Success || r.Index != 5 {
			t.Fatalf("response %v, want success at 5", r)
		}
	})
}

func TestRestartFromSnapshot(t *testing.T) {
	snap := Snapshot{Index: 10, Term: 4, Data: []byte("s")}
	for _, tc := range []struct {
		name               string
		hs                 HardState
		wantTerm, wantVote uint64
		wantCommit         uint64
	}{
		{"saved state is newer", HardState{Term: 6, Vote: 3, Commit: 12}, 6, 3, 12},
		// A crash right after saving a snapshot from the leader, before the
		// HardState that came with it.
		{"saved state is older", HardState{Term: 3, Vote: 2, Commit: 7}, 4, None, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := NewNode(Config{
				ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{0},
				Snapshot: snap, HardState: tc.hs, Entries: entriesFrom(11, 4, 4),
			})
			if err != nil {
				t.Fatal(err)
			}
			st := n.Status()
			if st.Term != tc.wantTerm || st.Vote != tc.wantVote || st.Commit != tc.wantCommit ||
				st.Applied != 10 || st.SnapshotIndex != 10 || st.LastIndex != 12 {
				t.Fatalf("status %+v", st)
			}
			rd := handle(n)
			if want := (HardState{Term: tc.wantTerm, Vote: tc.wantVote, Commit: tc.wantCommit}); tc.hs != want && rd.HardState != want {
				t.Fatalf("first Ready saves %+v, want %+v", rd.HardState, want)
			}
		})
	}
	if _, err := NewNode(Config{ID: 1, Peers: fivePeers, ElectionTick: 10, HeartbeatTick: 1, Rand: fixedRand{0},
		Snapshot: snap, Entries: entriesFrom(12, 4)}); err == nil {
		t.Error("NewNode accepted entries that do not follow the snapshot")
	}
}

// TestKeepEntries: with KeepEntries, Compact keeps some entries the
// snapshot covers, and a follower only that far behind catches up from the
// log, without a snapshot.
func TestKeepEntries(t *testing.T) {
	c := newCluster(t, 3, 0)
	for _, id := range c.ids {
		n, err := NewNode(Config{ID: id, Peers: c.ids, ElectionTick: 10, HeartbeatTick: 1,
			Rand: fixedRand{0}, KeepEntries: 5})
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = n
	}
	c.elect(1, all)
	c.deliver(all)
	cut := func(m Message) bool { return m.To != 3 && m.From != 3 }
	for i := range 4 { // n3 misses 4 entries
		c.propose(1, fmt.Sprintf("cmd-%d", i))
	}
	c.deliver(cut)
	snap := c.compact(1)
	if st := c.nodes[1].Status(); st.SnapshotIndex != 5 || st.FirstIndex != 1 {
		t.Fatalf("after compacting with KeepEntries 5: %+v; want snapshot 5, log still from 1", st)
	}
	var snaps int
	for range 5 {
		c.tick(1, func(m Message) bool {
			if m.Type == MsgSnap {
				snaps++
			}
			return true
		})
	}
	if snaps != 0 || c.nodes[3].Status().Commit != snap.Index {
		t.Fatalf("n3 got %d snapshots and is at %+v; want it caught up from the kept log", snaps, c.nodes[3].Status())
	}
	for i := range 10 {
		c.propose(1, fmt.Sprintf("more-%d", i))
	}
	c.deliver(all)
	c.compact(1)
	if st := c.nodes[1].Status(); st.SnapshotIndex != 15 || st.FirstIndex != 11 {
		t.Fatalf("after another compaction: %+v; want snapshot 15, log from 11", st)
	}
}
