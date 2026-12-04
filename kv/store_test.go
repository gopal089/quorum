package kv

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func put(k, v string) Command { return Command{Op: OpPut, Key: k, Value: []byte(v)} }
func get(k string) Command    { return Command{Op: OpGet, Key: k} }
func del(k string) Command    { return Command{Op: OpDelete, Key: k} }

func TestStoreApply(t *testing.T) {
	// Each step runs against the same store, in order.
	steps := []struct {
		cmd       Command
		wantFound bool
		wantValue string // checked for GETs that find the key
	}{
		{get("color"), false, ""},
		{put("color", "blue"), false, ""}, // new key
		{get("color"), true, "blue"},
		{put("color", "green"), true, ""}, // overwrite
		{get("color"), true, "green"},
		{put("size", "large"), false, ""},
		{del("color"), true, ""},
		{get("color"), false, ""},
		{del("color"), false, ""}, // deleting a missing key is fine
		{get("size"), true, "large"},
		{put("blank", ""), false, ""}, // an empty value is not a missing key
		{get("blank"), true, ""},
	}
	s := NewStore()
	for i, step := range steps {
		res, err := s.Apply(step.cmd)
		if err != nil {
			t.Fatalf("step %d (%v %q): %v", i, step.cmd.Op, step.cmd.Key, err)
		}
		if res.Found != step.wantFound {
			t.Fatalf("step %d (%v %q): Found = %v, want %v", i, step.cmd.Op, step.cmd.Key, res.Found, step.wantFound)
		}
		if step.cmd.Op == OpGet && res.Found && string(res.Value) != step.wantValue {
			t.Fatalf("step %d (GET %q): Value = %q, want %q", i, step.cmd.Key, res.Value, step.wantValue)
		}
		if step.cmd.Op != OpGet && res.Value != nil {
			t.Fatalf("step %d (%v %q): Value = %q, want nil", i, step.cmd.Op, step.cmd.Key, res.Value)
		}
	}
	if got := s.Len(); got != 2 {
		t.Fatalf("Len() = %d, want 2 (size, blank)", got)
	}
}

func TestStoreRejectsInvalidCommands(t *testing.T) {
	s := NewStore()
	for _, cmd := range []Command{
		{Op: 0, Key: "k"},
		{Op: OpPut, Key: "", Value: []byte("v")},
		{Op: OpGet, Key: "k", Value: []byte("v")},
	} {
		if _, err := s.Apply(cmd); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("Apply(%+v) = %v, want ErrInvalidCommand", cmd, err)
		}
	}
	if s.Len() != 0 {
		t.Fatalf("invalid commands changed the store: Len() = %d", s.Len())
	}
}

func TestStoreDoesNotShareMemoryWithCallers(t *testing.T) {
	s := NewStore()
	value := []byte("original")
	if _, err := s.Apply(Command{Op: OpPut, Key: "k", Value: value}); err != nil {
		t.Fatal(err)
	}
	copy(value, "XXXXXXXX") // caller reuses its buffer after PUT

	res, err := s.Apply(get("k"))
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Value) != "original" {
		t.Fatalf("stored value changed with the caller's buffer: %q", res.Value)
	}
	res.Value[0] = 'Y' // caller edits what GET returned

	again, err := s.Apply(get("k"))
	if err != nil {
		t.Fatal(err)
	}
	if string(again.Value) != "original" {
		t.Fatalf("stored value changed through a GET result: %q", again.Value)
	}
}

// TestStoreIsDeterministic replays the same commands into two stores and
// expects identical contents: the property log replay depends on.
func TestStoreIsDeterministic(t *testing.T) {
	var cmds []Command
	for i := range 200 {
		k := fmt.Sprintf("k%d", i%17)
		switch i % 3 {
		case 0, 1:
			cmds = append(cmds, put(k, fmt.Sprintf("v%d", i)))
		case 2:
			cmds = append(cmds, del(k))
		}
	}
	a, b := NewStore(), NewStore()
	for _, c := range cmds {
		if _, err := a.Apply(c); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Apply(c); err != nil {
			t.Fatal(err)
		}
	}
	if a.Len() != b.Len() {
		t.Fatalf("Len differs: %d vs %d", a.Len(), b.Len())
	}
	for i := range 17 {
		k := fmt.Sprintf("k%d", i)
		ra, _ := a.Apply(get(k))
		rb, _ := b.Apply(get(k))
		if ra.Found != rb.Found || !bytes.Equal(ra.Value, rb.Value) {
			t.Fatalf("key %q differs: %+v vs %+v", k, ra, rb)
		}
	}
}

func TestStoreConcurrentUse(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 500 {
				k := fmt.Sprintf("g%d-%d", g, i%10)
				if _, err := s.Apply(put(k, fmt.Sprint(i))); err != nil {
					t.Error(err)
					return
				}
				if _, err := s.Apply(get(k)); err != nil {
					t.Error(err)
					return
				}
				if i%7 == 0 {
					if _, err := s.Apply(del(k)); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	if n := s.Len(); n > 80 {
		t.Fatalf("Len() = %d, want at most 80 keys", n)
	}
}

func BenchmarkStoreApply(b *testing.B) {
	s := NewStore()
	value := bytes.Repeat([]byte("v"), 100)
	b.Run("put", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			if _, err := s.Apply(Command{Op: OpPut, Key: fmt.Sprint(i % 1024), Value: value}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("get", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			if _, err := s.Apply(get(fmt.Sprint(i % 1024))); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestAppend(t *testing.T) {
	s := NewStore()
	app := func(k, v string) Result {
		t.Helper()
		res, err := s.Apply(Command{Op: OpAppend, Key: k, Value: []byte(v)})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := app("log", "a"); res.Found {
		t.Fatal("first APPEND reported the key as existing")
	}
	if res := app("log", "b"); !res.Found {
		t.Fatal("second APPEND reported the key as missing")
	}
	app("log", "c")
	if res, _ := s.Apply(get("log")); string(res.Value) != "abc" {
		t.Fatalf("value = %q, want %q", res.Value, "abc")
	}

	// An APPEND that would exceed MaxValueSize fails and changes nothing.
	big := Command{Op: OpAppend, Key: "log", Value: make([]byte, MaxValueSize-2)}
	if _, err := s.Apply(big); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("oversized APPEND = %v, want ErrInvalidCommand", err)
	}
	if res, _ := s.Apply(get("log")); string(res.Value) != "abc" {
		t.Fatalf("value = %q after a failed APPEND, want it unchanged", res.Value)
	}
}

func TestDuplicateRequestsApplyOnce(t *testing.T) {
	s := NewStore()
	appendReq := func(seq uint64, v string) Command {
		return Command{Op: OpAppend, Key: "log", Value: []byte(v), ClientID: 7, Seq: seq}
	}
	steps := []struct {
		cmd           Command
		wantDuplicate bool
		wantValue     string // value of "log" afterwards
	}{
		{appendReq(1, "a"), false, "a"},
		{appendReq(1, "a"), true, "a"}, // a retry: not applied again
		{appendReq(2, "b"), false, "ab"},
		{appendReq(2, "b"), true, "ab"},
		{appendReq(2, "b"), true, "ab"},
		{appendReq(5, "c"), false, "abc"}, // gaps in numbering are fine
	}
	for i, st := range steps {
		res, err := s.Apply(st.cmd)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if res.Duplicate != st.wantDuplicate {
			t.Fatalf("step %d (seq %d): Duplicate = %v, want %v", i, st.cmd.Seq, res.Duplicate, st.wantDuplicate)
		}
		if got, _ := s.Apply(get("log")); string(got.Value) != st.wantValue {
			t.Fatalf("step %d: value = %q, want %q", i, got.Value, st.wantValue)
		}
	}

	// A retried GET returns the value it saw the first time, even if the
	// key changed since.
	r1, _ := s.Apply(Command{Op: OpGet, Key: "log", ClientID: 8, Seq: 1})
	s.Apply(Command{Op: OpPut, Key: "log", Value: []byte("new")})
	r2, _ := s.Apply(Command{Op: OpGet, Key: "log", ClientID: 8, Seq: 1})
	if string(r1.Value) != "abc" || string(r2.Value) != "abc" || !r2.Duplicate {
		t.Fatalf("GET then retried GET = %q, %q (duplicate=%v), want the saved %q twice", r1.Value, r2.Value, r2.Duplicate, "abc")
	}

	// A request older than the client's latest is refused.
	if _, err := s.Apply(appendReq(3, "late")); !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("stale request = %v, want ErrStaleRequest", err)
	}
	// Other clients and requests without a client ID are independent.
	if res, _ := s.Apply(Command{Op: OpAppend, Key: "x", Value: []byte("1"), ClientID: 9, Seq: 1}); res.Duplicate {
		t.Fatal("another client's request 1 was treated as a duplicate")
	}
	for range 2 {
		if res, _ := s.Apply(Command{Op: OpAppend, Key: "y", Value: []byte("z")}); res.Duplicate {
			t.Fatal("a request without a client ID was treated as a duplicate")
		}
	}
	if got, _ := s.Apply(get("y")); string(got.Value) != "zz" {
		t.Fatalf("y = %q, want %q (no deduplication without a client ID)", got.Value, "zz")
	}
}

func TestFailedRequestIsRememberedToo(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "k", Value: make([]byte, MaxValueSize)})
	tooBig := Command{Op: OpAppend, Key: "k", Value: []byte("x"), ClientID: 3, Seq: 1}
	_, err1 := s.Apply(tooBig)
	s.Apply(Command{Op: OpPut, Key: "k", Value: []byte("small")}) // now it would fit
	res, err2 := s.Apply(tooBig)
	if err1 == nil || err2 == nil || err1.Error() != err2.Error() || !res.Duplicate {
		t.Fatalf("errors %v then %v (duplicate=%v), want the same error replayed", err1, err2, res.Duplicate)
	}
	if got, _ := s.Apply(get("k")); string(got.Value) != "small" {
		t.Fatalf("k = %q: the retried request ran again", got.Value)
	}
}

// TestSessionsAreRebuiltByReplay replays one log into a fresh store, as a
// restarted node does, and expects the same data, the same session table
// (so retries are still recognized), and the same Hash.
func TestSessionsAreRebuiltByReplay(t *testing.T) {
	var log []Command
	for seq := uint64(1); seq <= 50; seq++ {
		client := seq%3 + 1
		log = append(log, Command{Op: OpAppend, Key: fmt.Sprintf("k%d", seq%5), Value: []byte{byte('a' + seq%26)},
			ClientID: client, Seq: seq})
		if seq%7 == 0 {
			log = append(log, log[len(log)-1]) // a retry that reached the log twice
		}
	}
	a, b := NewStore(), NewStore()
	for _, c := range log {
		ra, errA := a.Apply(c)
		rb, errB := b.Apply(c)
		if ra.Duplicate != rb.Duplicate || (errA == nil) != (errB == nil) {
			t.Fatalf("stores disagree on %+v", c)
		}
	}
	if a.Hash() != b.Hash() || a.Sessions() != 3 {
		t.Fatalf("hashes %x and %x, sessions %d; want equal hashes and 3 sessions", a.Hash(), b.Hash(), a.Sessions())
	}
	last := log[len(log)-1]
	if res, _ := b.Apply(last); !res.Duplicate {
		t.Fatal("after replay, a retry of the last request was not recognized")
	}

	c := NewStore()
	for _, cmd := range log[:len(log)-1] {
		c.Apply(cmd)
	}
	if c.Hash() == a.Hash() {
		t.Fatal("a store missing the last command has the same hash")
	}
}
