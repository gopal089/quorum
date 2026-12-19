package kv

import (
	"bytes"
	"errors"
	"testing"
)

// sessionCmd tags cmd with a client ID and sequence number.
func sessionCmd(cmd Command, client, seq uint64) Command {
	cmd.ClientID, cmd.Seq = client, seq
	return cmd
}

// busyStore returns a store with data and a session table holding every
// kind of saved result: a found value, a missing key, an empty value and
// an error.
func busyStore(t *testing.T) *Store {
	t.Helper()
	s := NewStore()
	big := make([]byte, MaxValueSize)
	for _, cmd := range []Command{
		put("a", "1"),
		put("blank", ""),
		sessionCmd(put("b", "2"), 7, 1),
		sessionCmd(get("b"), 8, 3),      // found value
		sessionCmd(get("nope"), 9, 1),   // missing key
		sessionCmd(get("blank"), 10, 4), // empty value
		sessionCmd(put("huge", ""), 11, 1),
		del("a"),
	} {
		if _, err := s.Apply(cmd); err != nil {
			t.Fatalf("setup %v: %v", cmd.Op, err)
		}
	}
	if _, err := s.Apply(sessionCmd(Command{Op: OpPut, Key: "huge", Value: big}, 11, 2)); err != nil {
		t.Fatalf("setup: %v", err)
	}
	// An APPEND that would make "huge" too big fails; the session keeps the error.
	if _, err := s.Apply(sessionCmd(Command{Op: OpAppend, Key: "huge", Value: []byte("x")}, 11, 3)); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("setup: oversized append = %v", err)
	}
	return s
}

func TestSnapshotRestoresTheSameState(t *testing.T) {
	orig := busyStore(t)
	snap := orig.Snapshot()
	if !bytes.Equal(snap, orig.Snapshot()) {
		t.Fatal("two snapshots of the same state differ")
	}
	restored := NewStore()
	if _, err := restored.Apply(put("old", "gone")); err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if restored.Hash() != orig.Hash() || restored.Len() != orig.Len() || restored.Sessions() != orig.Sessions() {
		t.Fatalf("restored state differs: hash %x vs %x, %d vs %d keys, %d vs %d sessions",
			restored.Hash(), orig.Hash(), restored.Len(), orig.Len(), restored.Sessions(), orig.Sessions())
	}
	if !bytes.Equal(restored.Snapshot(), snap) {
		t.Fatal("snapshot of the restored store differs from the original snapshot")
	}

	// Both stores answer every later command the same way, retries included.
	for _, cmd := range []Command{
		sessionCmd(get("b"), 8, 3),      // duplicate of a GET: the saved value
		sessionCmd(get("nope"), 9, 1),   // duplicate of a GET that found nothing
		sessionCmd(get("blank"), 10, 4), // duplicate of a GET of an empty value
		sessionCmd(Command{Op: OpAppend, Key: "huge", Value: []byte("x")}, 11, 3), // duplicate of a failure
		sessionCmd(put("b", "3"), 7, 1),                                           // duplicate write: not applied again
		sessionCmd(put("c", "5"), 7, 2),                                           // a new request
		sessionCmd(get("c"), 7, 1),                                                // stale
		get("blank"),
		get("a"),
	} {
		r1, err1 := orig.Apply(cmd)
		r2, err2 := restored.Apply(cmd)
		if r1.Found != r2.Found || r1.Duplicate != r2.Duplicate || !bytes.Equal(r1.Value, r2.Value) ||
			(r1.Value == nil) != (r2.Value == nil) || errText(err1) != errText(err2) ||
			errors.Is(err1, ErrInvalidCommand) != errors.Is(err2, ErrInvalidCommand) ||
			errors.Is(err1, ErrStaleRequest) != errors.Is(err2, ErrStaleRequest) {
			t.Errorf("%v %q (client %d, seq %d): original %+v, %v; restored %+v, %v",
				cmd.Op, cmd.Key, cmd.ClientID, cmd.Seq, r1, err1, r2, err2)
		}
	}
	if restored.Hash() != orig.Hash() {
		t.Fatal("the stores drifted apart after the same commands")
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestRestoreRejectsBadSnapshots(t *testing.T) {
	good := busyStore(t).Snapshot()
	for name, data := range map[string][]byte{
		"empty":            nil,
		"wrong magic":      append([]byte("XYZ"), good[3:]...),
		"wrong version":    append(append([]byte("QKV"), 9), good[4:]...),
		"cut short":        good[:len(good)-3],
		"extra bytes":      append(append([]byte(nil), good...), 0),
		"huge key count":   append([]byte("QKV\x01"), 0xff, 0xff, 0xff, 0xff, 0x0f),
		"empty key":        []byte("QKV\x01\x01\x00\x00\x00"),
		"repeated key":     []byte("QKV\x01\x02\x01k\x00\x01k\x00\x00"),
		"zero client id":   []byte("QKV\x01\x00\x01\x00\x01\x00\x00\x00\x00"),
		"bad error kind":   []byte("QKV\x01\x00\x01\x05\x01\x00\x00\x07\x00"),
		"missing sessions": []byte("QKV\x01\x00"),
	} {
		s := busyStore(t)
		before := s.Hash()
		if err := s.Restore(data); !errors.Is(err, ErrBadSnapshot) {
			t.Errorf("%s: Restore = %v, want ErrBadSnapshot", name, err)
		}
		if s.Hash() != before {
			t.Errorf("%s: a failed Restore changed the store", name)
		}
	}
}

func FuzzRestore(f *testing.F) {
	f.Add(NewStore().Snapshot())
	s := NewStore()
	for _, c := range []Command{put("k", "v"), sessionCmd(get("k"), 3, 1)} {
		if _, err := s.Apply(c); err != nil {
			f.Fatal(err)
		}
	}
	f.Add(s.Snapshot())
	f.Fuzz(func(t *testing.T, data []byte) {
		st := NewStore()
		if err := st.Restore(data); err != nil {
			return
		}
		// Whatever decodes must encode back to a snapshot that restores to
		// the same state.
		again := NewStore()
		if err := again.Restore(st.Snapshot()); err != nil || again.Hash() != st.Hash() {
			t.Fatalf("re-encoded snapshot did not round trip: %v", err)
		}
	})
}
