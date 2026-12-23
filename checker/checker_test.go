package checker

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// put, appendOp, get and del build operations: client, key, value, the
// answer, then call and return times.
func put(client int, key, value string, found bool, call, ret int64) Operation {
	return Operation{Client: client, Kind: Put, Key: key, Value: value, Found: found, Call: call, Return: ret}
}

func appendOp(client int, key, value string, found bool, call, ret int64) Operation {
	return Operation{Client: client, Kind: Append, Key: key, Value: value, Found: found, Call: call, Return: ret}
}

func get(client int, key, value string, found bool, call, ret int64) Operation {
	return Operation{Client: client, Kind: Get, Key: key, Output: value, Found: found, Call: call, Return: ret}
}

func del(client int, key string, found bool, call, ret int64) Operation {
	return Operation{Client: client, Kind: Delete, Key: key, Found: found, Call: call, Return: ret}
}

func unknown(op Operation) Operation {
	op.Unknown = true
	op.Return = 0
	return op
}

func TestCheck(t *testing.T) {
	tests := []struct {
		name    string
		history []Operation
		ok      bool
	}{
		{"empty", nil, true},
		{
			"one client, one at a time",
			[]Operation{
				get(0, "x", "", false, 0, 1),
				put(0, "x", "a", false, 2, 3),
				appendOp(0, "x", "b", true, 4, 5),
				get(0, "x", "ab", true, 6, 7),
				del(0, "x", true, 8, 9),
				get(0, "x", "", false, 10, 11),
			},
			true,
		},
		{
			// The classic stale read: the write finished before the read began,
			// yet the read returned the old value.
			"stale read",
			[]Operation{
				put(0, "x", "1", false, 0, 10),
				put(1, "x", "2", true, 20, 30),
				get(2, "x", "1", true, 40, 50),
			},
			false,
		},
		{
			"a read overlapping a write may see either value",
			[]Operation{
				put(0, "x", "1", false, 0, 10),
				put(1, "x", "2", true, 20, 60),
				get(2, "x", "1", true, 30, 40),
				get(3, "x", "2", true, 50, 70),
			},
			true,
		},
		{
			// Once a read has seen the new value, a later read must not go back.
			"reads going back in time",
			[]Operation{
				put(0, "x", "1", false, 0, 10),
				put(1, "x", "2", true, 20, 100),
				get(2, "x", "2", true, 30, 40),
				get(3, "x", "1", true, 50, 60),
			},
			false,
		},
		{
			"an append applied twice",
			[]Operation{
				appendOp(0, "log", "a;", false, 0, 10),
				get(1, "log", "a;a;", true, 20, 30),
			},
			false,
		},
		{
			"wrong 'existed before' answer",
			[]Operation{put(0, "x", "1", true, 0, 10)},
			false,
		},
		{
			"unknown write that did happen",
			[]Operation{
				unknown(appendOp(0, "log", "a;", false, 0, 0)),
				get(1, "log", "a;", true, 20, 30),
			},
			true,
		},
		{
			"unknown write that never happened",
			[]Operation{
				unknown(appendOp(0, "log", "a;", false, 0, 0)),
				get(1, "log", "", false, 20, 30),
			},
			true,
		},
		{
			"unknown write cannot happen before it was sent",
			[]Operation{
				get(1, "log", "a;", true, 0, 10),
				unknown(appendOp(0, "log", "a;", false, 20, 0)),
			},
			false,
		},
		{
			"keys are independent",
			[]Operation{
				put(0, "x", "1", false, 0, 10),
				put(1, "y", "2", false, 0, 10),
				get(2, "x", "1", true, 20, 30),
				get(2, "y", "2", true, 40, 50),
			},
			true,
		},
		{
			"unknown reads are ignored",
			[]Operation{
				put(0, "x", "1", false, 0, 10),
				unknown(get(1, "x", "nonsense", true, 20, 0)),
			},
			true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := Check(tc.history, 0)
			if r.Linearizable != tc.ok || r.TimedOut {
				t.Fatalf("Check = %+v, want linearizable=%v", r, tc.ok)
			}
		})
	}
}

func TestVisualize(t *testing.T) {
	r := Check([]Operation{
		put(0, "x", "1", false, 0, 10),
		get(1, "x", "", false, 20, 30),
	}, 0)
	if r.Linearizable {
		t.Fatal("setup: the history should not be linearizable")
	}
	path := filepath.Join(t.TempDir(), "viz.html")
	if len(r.BadKeys) != 1 || r.BadKeys[0] != "x" {
		t.Fatalf("BadKeys = %v, want [x]", r.BadKeys)
	}
	if err := r.Visualize(path); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(b), "<html") {
		t.Fatalf("visualization: %d bytes, %v", len(b), err)
	}
}

// TestVisualizeSurvivesAModelThatIsNotDeterministic checks that a model
// that changes its mind makes Visualize fail instead of panic, so that the
// failing run is still reported.
func TestVisualizeSurvivesAModelThatIsNotDeterministic(t *testing.T) {
	steps := 0
	model := porcupine.Model{
		Init: func() any { return 0 },
		Step: func(st, _, _ any) (bool, any) { steps++; return steps == 1, st },
	}
	r := check(model, []porcupine.Operation{{Input: 1, Output: 1, Call: 0, Return: 1}}, 0)
	if !r.Linearizable {
		t.Fatal("setup: the first look at the history should pass")
	}
	if err := r.Visualize(filepath.Join(t.TempDir(), "viz.html")); err == nil || !strings.Contains(err.Error(), "different answers") {
		t.Fatalf("Visualize = %v, want an error about the model", err)
	}
}

// TestLongHistoryIsFast checks a history of the size the simulator produces
// (hundreds of operations, a handful of keys, many clients overlapping).
func TestLongHistoryIsFast(t *testing.T) {
	var h []Operation
	values := map[string]string{}
	var now int64
	for i := range 2000 {
		key := fmt.Sprintf("k%d", i%5)
		client := i % 8
		switch i % 3 {
		case 0:
			v := fmt.Sprintf("%d;", i)
			h = append(h, appendOp(client, key, v, values[key] != "", now, now+3))
			values[key] += v
		case 1:
			h = append(h, get(client, key, values[key], values[key] != "", now, now+3))
		case 2:
			v := fmt.Sprintf("p%d", i)
			h = append(h, put(client, key, v, values[key] != "", now, now+3))
			values[key] = v
		}
		now += 2 // neighbors overlap
	}
	start := time.Now()
	r := Check(h, 10*time.Second)
	if !r.Linearizable || r.TimedOut || r.Operations != 2000 {
		t.Fatalf("Check = %+v", r)
	}
	t.Logf("checked %d operations in %v", r.Operations, time.Since(start).Round(time.Millisecond))
}

func TestSortByCall(t *testing.T) {
	h := []Operation{get(0, "x", "", false, 5, 6), get(1, "x", "", false, 1, 9), get(2, "x", "", false, 1, 2)}
	SortByCall(h)
	if h[0].Client != 2 || h[1].Client != 1 || h[2].Client != 0 {
		t.Fatalf("order = %d %d %d", h[0].Client, h[1].Client, h[2].Client)
	}
}
