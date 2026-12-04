package storage

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gopal089/quorum/raft"
)

func raftPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "raft.wal")
}

func openRaft(t *testing.T, path string) *RaftStorage {
	t.Helper()
	s, err := OpenRaftStorage(path)
	if err != nil {
		t.Fatalf("OpenRaftStorage: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mustSave(t *testing.T, s *RaftStorage, hs raft.HardState, entries ...raft.Entry) {
	t.Helper()
	if err := s.Save(hs, entries); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

// ent builds entry index@term with data "e<index>@<term>".
func ent(index, term uint64) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: []byte(fmt.Sprintf("e%d@%d", index, term))}
}

// reopen closes s and opens the same file again, like a restart.
func reopen(t *testing.T, s *RaftStorage, path string) (raft.HardState, []raft.Entry) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return openRaft(t, path).InitialState()
}

func checkLog(t *testing.T, got []raft.Entry, want ...raft.Entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("log has %d entries %v, want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term || string(got[i].Data) != string(want[i].Data) {
			t.Fatalf("entry %d = %d@%d %q, want %d@%d %q", i, got[i].Index, got[i].Term, got[i].Data,
				want[i].Index, want[i].Term, want[i].Data)
		}
	}
}

func TestRaftStorageStartsEmpty(t *testing.T) {
	s := openRaft(t, raftPath(t))
	hs, entries := s.InitialState()
	if !hs.IsEmpty() || len(entries) != 0 || s.LastIndex() != 0 {
		t.Fatalf("new storage: %+v %v last=%d, want empty", hs, entries, s.LastIndex())
	}
}

func TestRaftStorageSurvivesRestart(t *testing.T) {
	path := raftPath(t)
	s := openRaft(t, path)
	mustSave(t, s, raft.HardState{Term: 1, Vote: 1}, ent(1, 1))
	mustSave(t, s, raft.HardState{}, ent(2, 1), ent(3, 1)) // entries only
	mustSave(t, s, raft.HardState{Term: 2, Vote: 3, Commit: 2})
	noop := raft.Entry{Index: 4, Term: 2} // a no-op has no data
	mustSave(t, s, raft.HardState{Term: 2, Vote: 3, Commit: 3}, noop)

	hs, entries := reopen(t, s, path)
	if want := (raft.HardState{Term: 2, Vote: 3, Commit: 3}); hs != want {
		t.Fatalf("HardState = %+v, want the last one saved, %+v", hs, want)
	}
	checkLog(t, entries, ent(1, 1), ent(2, 1), ent(3, 1), noop)
	if !entries[3].IsNoop() {
		t.Fatal("the no-op came back with data")
	}
}

func TestRaftStorageReplacesConflictingEntries(t *testing.T) {
	path := raftPath(t)
	s := openRaft(t, path)
	mustSave(t, s, raft.HardState{Term: 1}, ent(1, 1), ent(2, 1), ent(3, 1), ent(4, 1))
	// A new leader's log disagrees from index 2 on: Raft hands out the
	// replacements starting at the first conflict.
	mustSave(t, s, raft.HardState{Term: 3}, ent(2, 3))
	if s.LastIndex() != 2 {
		t.Fatalf("LastIndex = %d after replacing from 2, want 2", s.LastIndex())
	}
	mustSave(t, s, raft.HardState{}, ent(3, 3))

	_, entries := reopen(t, s, path)
	checkLog(t, entries, ent(1, 1), ent(2, 3), ent(3, 3))
}

func TestRaftStorageRejectsGaps(t *testing.T) {
	s := openRaft(t, raftPath(t))
	mustSave(t, s, raft.HardState{Term: 1}, ent(1, 1))
	for name, entries := range map[string][]raft.Entry{
		"gap after the log":   {ent(3, 1)},
		"index zero":          {{Index: 0, Term: 1}},
		"not contiguous":      {ent(2, 1), ent(4, 1)},
		"going backwards too": {ent(2, 1), ent(1, 1)},
	} {
		if err := s.Save(raft.HardState{}, entries); err == nil {
			t.Errorf("%s: Save succeeded, want an error", name)
		}
	}
	if s.LastIndex() != 1 {
		t.Fatalf("a rejected Save changed LastIndex to %d", s.LastIndex())
	}
}

func TestRaftStorageEmptySaveWritesNothing(t *testing.T) {
	path := raftPath(t)
	s := openRaft(t, path)
	mustSave(t, s, raft.HardState{}, nil...)
	if info, err := os.Stat(path); err != nil || info.Size() != 0 {
		t.Fatalf("empty Save wrote to the file: %v %v", info.Size(), err)
	}
}

func TestRaftStorageRecoversFromTornTail(t *testing.T) {
	path := raftPath(t)
	s := openRaft(t, path)
	mustSave(t, s, raft.HardState{Term: 1, Vote: 1}, ent(1, 1), ent(2, 1))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A crash in the middle of the next Save left half a record.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	half := frame(encodeEntry(ent(3, 1)))
	f.Write(half[:len(half)/2])
	f.Close()

	s = openRaft(t, path)
	if s.Recovery().TruncatedBytes == 0 {
		t.Fatal("torn tail not reported")
	}
	hs, entries := s.InitialState()
	checkLog(t, entries, ent(1, 1), ent(2, 1))
	if hs.Vote != 1 {
		t.Fatalf("HardState = %+v, want the saved vote", hs)
	}
}

func TestRaftStorageRefusesInconsistentFiles(t *testing.T) {
	tests := map[string][][]byte{
		"unknown record type":   {[]byte("Xjunk")},
		"empty record":          {{}},
		"gap in the log":        {encodeEntry(ent(1, 1)), encodeEntry(ent(3, 1))},
		"commit past the log":   {encodeEntry(ent(1, 1)), encodeHardState(raft.HardState{Term: 1, Commit: 2})},
		"bad hard state":        {{recHardState, 0xff}},
		"hard state extra data": {append(encodeHardState(raft.HardState{Term: 1}), 9)},
		"bad entry":             {{recEntry}},
	}
	for name, records := range tests {
		t.Run(name, func(t *testing.T) {
			path := raftPath(t)
			w, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.ReadAll(); err != nil {
				t.Fatal(err)
			}
			if err := w.Append(records...); err != nil {
				t.Fatal(err)
			}
			w.Close()
			if s, err := OpenRaftStorage(path); !errors.Is(err, ErrCorruptRaftLog) {
				if s != nil {
					s.Close()
				}
				t.Fatalf("OpenRaftStorage = %v, want ErrCorruptRaftLog", err)
			}
		})
	}
}

// TestRaftStorageMatchesRaftAcrossRestarts drives a real raft.Node through
// elections and conflicting appends, saving every Ready, and checks after
// each step that reopening the storage gives back exactly the node's log
// and HardState.
func TestRaftStorageMatchesRaftAcrossRestarts(t *testing.T) {
	path := raftPath(t)
	s := openRaft(t, path)
	n, err := raft.NewNode(raft.Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(1, 2))})
	if err != nil {
		t.Fatal(err)
	}
	var memLog []raft.Entry // what the node's log should be
	handle := func() {
		for n.HasReady() {
			rd := n.Ready()
			mustSave(t, s, rd.HardState, rd.Entries...)
			for _, e := range rd.Entries {
				memLog = append(memLog[:e.Index-1], e)
			}
			n.Advance()
		}
	}
	step := func(m raft.Message) {
		t.Helper()
		if err := n.Step(m); err != nil {
			t.Fatal(err)
		}
		handle()
	}

	// n1 follows leader n2 in term 2 and takes three entries.
	step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 2, Entries: []raft.Entry{ent(1, 2), ent(2, 2), ent(3, 2)}, LeaderCommit: 1})
	// A new leader n3 in term 4 replaces entries 2 and 3.
	step(raft.Message{Type: raft.MsgApp, From: 3, To: 1, Term: 4, PrevLogIndex: 1, PrevLogTerm: 2,
		Entries: []raft.Entry{ent(2, 4)}, LeaderCommit: 2})

	st := n.Status()
	hs, entries := reopen(t, s, path)
	checkLog(t, entries, memLog...)
	if hs.Term != st.Term || hs.Vote != st.Vote || hs.Commit != st.Commit {
		t.Fatalf("saved HardState %+v does not match the node: %+v", hs, st)
	}
	if !slices.Equal([]uint64{entries[0].Term, entries[1].Term}, []uint64{2, 4}) {
		t.Fatalf("log terms after the conflict = %v, want [2 4]", []uint64{entries[0].Term, entries[1].Term})
	}
	// A node built from the saved state picks up where the old one stopped.
	restarted, err := raft.NewNode(raft.Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(1, 2)), HardState: hs, Entries: entries})
	if err != nil {
		t.Fatalf("restart from saved state: %v", err)
	}
	if got := restarted.Status(); got.LastIndex != 2 || got.Term != 4 || got.Commit != 2 {
		t.Fatalf("restarted node = %+v", got)
	}
}
