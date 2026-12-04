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
