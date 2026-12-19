package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gopal089/quorum/raft"
)

func snapPath(walPath string) string { return filepath.Join(filepath.Dir(walPath), "raft.snap") }

// savedLog saves entries 1..n in term 1 and a HardState committing them up
// to commit, and returns the storage.
func savedLog(t *testing.T, path string, n, commit uint64) *RaftStorage {
	t.Helper()
	s := openRaft(t, path)
	var es []raft.Entry
	for i := uint64(1); i <= n; i++ {
		es = append(es, ent(i, 1))
	}
	mustSave(t, s, raft.HardState{Term: 1, Vote: 1, Commit: commit}, es...)
	return s
}

func TestSnapshotCompactsTheWAL(t *testing.T) {
	path := raftPath(t)
	s := savedLog(t, path, 100, 100)
	before := s.WALSize()
	snap := raft.Snapshot{Index: 95, Term: 1, Data: []byte("state at 95")}
	if err := s.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if after := s.WALSize(); after >= before/10 {
		t.Fatalf("WAL is %d bytes after the snapshot, %d before: it should have shrunk", after, before)
	}
	// The log keeps going after the snapshot.
	mustSave(t, s, raft.HardState{Term: 2, Vote: 1, Commit: 101}, ent(101, 2))
	if err := s.Save(raft.HardState{}, []raft.Entry{ent(90, 2)}); err == nil {
		t.Fatal("Save accepted an entry the snapshot covers")
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openRaft(t, path)
	got := s2.Snapshot()
	if got.Index != 95 || got.Term != 1 || string(got.Data) != "state at 95" {
		t.Fatalf("snapshot after reopen = %d@%d %q", got.Index, got.Term, got.Data)
	}
	hs, entries := s2.InitialState()
	if hs != (raft.HardState{Term: 2, Vote: 1, Commit: 101}) {
		t.Fatalf("hard state %+v", hs)
	}
	checkLog(t, entries, ent(96, 1), ent(97, 1), ent(98, 1), ent(99, 1), ent(100, 1), ent(101, 2))
	if s2.LastIndex() != 101 {
		t.Fatalf("LastIndex = %d", s2.LastIndex())
	}
	if _, err := os.Stat(snapPath(path) + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a temporary snapshot file was left behind: %v", err)
	}
}

// TestSnapshotFromLeaderReplacesConflictingLog: Figure 13, rule 7. The
// saved log's entry at the snapshot's index has another term, so nothing
// after the snapshot is kept, here or after a restart.
func TestSnapshotFromLeaderReplacesConflictingLog(t *testing.T) {
	path := raftPath(t)
	s := savedLog(t, path, 10, 2) // entries 3-10 are not committed and can conflict
	if err := s.SaveSnapshot(raft.Snapshot{Index: 8, Term: 3, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if s.LastIndex() != 8 {
		t.Fatalf("LastIndex = %d, want 8: the conflicting entries are gone", s.LastIndex())
	}
	_, entries := reopen(t, s, path)
	checkLog(t, entries)

	// A snapshot past the end of the log replaces it all too.
	path = raftPath(t)
	s = savedLog(t, path, 3, 3)
	if err := s.SaveSnapshot(raft.Snapshot{Index: 50, Term: 2, Data: []byte("y")}); err != nil {
		t.Fatal(err)
	}
	mustSave(t, s, raft.HardState{Term: 2, Commit: 51}, ent(51, 2))
	_, entries = reopen(t, s, path)
	checkLog(t, entries, ent(51, 2))
}

// TestCrashWhileSavingSnapshot crashes at each step of SaveSnapshot and
// checks that the storage reopens to a consistent state: the old one before
// the snapshot file was renamed into place, the new one after.
func TestCrashWhileSavingSnapshot(t *testing.T) {
	snap := raft.Snapshot{Index: 6, Term: 1, Data: []byte("state at 6")}
	for _, tc := range []struct {
		name     string
		crash    func(t *testing.T, path string) // leaves the files as a crash would
		wantSnap uint64
		wantLog  []raft.Entry
	}{
		{
			name: "half-written temporary snapshot file",
			crash: func(t *testing.T, path string) {
				writeFile(t, snapPath(path)+".tmp", encodeSnapshotFile(snap)[:10])
			},
			wantSnap: 0,
			wantLog:  []raft.Entry{ent(1, 1), ent(2, 1), ent(3, 1), ent(4, 1), ent(5, 1), ent(6, 1), ent(7, 1), ent(8, 1)},
		},
		{
			name: "snapshot renamed into place, WAL not rewritten yet",
			crash: func(t *testing.T, path string) {
				writeFile(t, snapPath(path), encodeSnapshotFile(snap))
			},
			wantSnap: 6,
			wantLog:  []raft.Entry{ent(7, 1), ent(8, 1)},
		},
		{
			name: "half-written temporary WAL",
			crash: func(t *testing.T, path string) {
				writeFile(t, snapPath(path), encodeSnapshotFile(snap))
				writeFile(t, path+".tmp", []byte("garbage"))
			},
			wantSnap: 6,
			wantLog:  []raft.Entry{ent(7, 1), ent(8, 1)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := raftPath(t)
			s := savedLog(t, path, 8, 8)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			tc.crash(t, path)
			s = openRaft(t, path)
			if got := s.Snapshot().Index; got != tc.wantSnap {
				t.Fatalf("snapshot at %d, want %d", got, tc.wantSnap)
			}
			_, entries := s.InitialState()
			checkLog(t, entries, tc.wantLog...)
			for _, tmp := range []string{path + ".tmp", snapPath(path) + ".tmp"} {
				if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("leftover %s was not removed", tmp)
				}
			}
			// The storage works normally afterwards.
			mustSave(t, s, raft.HardState{Term: 1, Commit: 9}, ent(9, 1))
			if err := s.SaveSnapshot(raft.Snapshot{Index: 9, Term: 1, Data: []byte("9")}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDamagedSnapshotIsRefused(t *testing.T) {
	path := raftPath(t)
	s := savedLog(t, path, 5, 5)
	if err := s.SaveSnapshot(raft.Snapshot{Index: 5, Term: 1, Data: []byte("precious")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(snapPath(path))
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-7] ^= 1 // flip one bit of the data
	writeFile(t, snapPath(path), b)
	if _, err := OpenRaftStorage(path); !errors.Is(err, ErrCorruptSnapshot) {
		t.Fatalf("open with a damaged snapshot = %v, want ErrCorruptSnapshot", err)
	}

	// A WAL that starts after a snapshot, with the snapshot file gone.
	if err := os.Remove(snapPath(path)); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRaftStorage(path); !errors.Is(err, ErrCorruptRaftLog) {
		t.Fatalf("open with the snapshot file missing = %v, want ErrCorruptRaftLog", err)
	}
}

func TestSnapshotFileFormat(t *testing.T) {
	snap := raft.Snapshot{Index: 1 << 40, Term: 7, Data: []byte("data")}
	got, err := decodeSnapshotFile(encodeSnapshotFile(snap))
	if err != nil || got.Index != snap.Index || got.Term != snap.Term || string(got.Data) != "data" {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
	good := encodeSnapshotFile(snap)
	for name, b := range map[string][]byte{
		"empty":     nil,
		"magic":     append([]byte("XSNP"), good[4:]...),
		"truncated": good[:len(good)-1],
		"index 0":   encodeSnapshotFile(raft.Snapshot{Term: 1}),
	} {
		if _, err := decodeSnapshotFile(b); err == nil {
			t.Errorf("%s: decoded", name)
		}
	}
}
