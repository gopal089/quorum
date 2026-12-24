package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runSim(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := run(args, &out, &errOut)
	return out.String() + errOut.String(), err
}

func TestStoryIsDeterministic(t *testing.T) {
	story, err := runSim(t, "-seed", "42")
	if err != nil {
		t.Fatalf("run: %v\n%s", err, story)
	}
	for _, want := range []string{
		"Simulating 5 Raft nodes for 300 ticks with seed 42 (story profile)",
		"becomes a candidate for term 1", "votes for", "becomes LEADER",
		"client c1 sends", "to its log as entry", "COMMITS", "gets its answer",
		"Safety:    OK", "Data:",
	} {
		if !strings.Contains(story, want) {
			t.Errorf("output has no %q:\n%s", want, story)
		}
	}
	again, _ := runSim(t, "-seed", "42")
	if again != story {
		t.Fatal("the same seed printed a different story")
	}
}

func TestOpsFlag(t *testing.T) {
	ops, err := runSim(t, "-seed", "42", "-ops", "20")
	if err != nil || !strings.Contains(ops, "2 clients, 20 operations") {
		t.Fatalf("-ops 20: %v\n%s", err, ops)
	}
	writes, _ := runSim(t, "-seed", "42", "-writes", "20")
	if writes != ops {
		t.Fatal("-writes is not the same as -ops")
	}
	none, err := runSim(t, "-seed", "42", "-ops", "0")
	if err != nil || !strings.Contains(none, "Clients:  none") || strings.Contains(none, "client c1 sends") {
		t.Fatalf("-ops 0: %v\n%s", err, none)
	}
}

func TestProfileSettingsCanBeOverridden(t *testing.T) {
	out, err := runSim(t, "-profile", "chaos", "-seed", "3", "-ticks", "100", "-drop", "0.3")
	if err != nil {
		t.Fatalf("run: %v\n%s", err, out)
	}
	for _, want := range []string{"chaos profile", "for 100 ticks", "30% of messages are lost", "power cut"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q", want)
		}
	}
}

func TestCheckPasses(t *testing.T) {
	out, err := runSim(t, "-seed", "1", "-check")
	if err != nil {
		t.Fatalf("-check on correct code: %v\n%s", err, out)
	}
	for _, want := range []string{"check profile", "Safety (Raft's guarantees, checked during the run): PASS",
		"Linearizability (Porcupine): PASS", "RESULT: PASS"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q:\n%s", want, out)
		}
	}
}

// TestCheckCatchesStaleReads plants bug (e), reads served from a leader's
// memory, on a seed where a cut-off leader answers a read: Raft's safety
// checks still pass, but Porcupine catches the stale read.
func TestCheckCatchesStaleReads(t *testing.T) {
	viz := filepath.Join(t.TempDir(), "viz.html")
	out, err := runSim(t, "-seed", "133", "-check", "-bugs", "stale-read", "-viz", viz)
	if !errors.Is(err, errFail) {
		t.Fatalf("-check with a planted stale-read bug = %v, want a failure\n%s", err, out)
	}
	for _, want := range []string{"Planted bug: stale-read", "Linearizability (Porcupine): FAIL", "on key", viz,
		"RESULT: FAIL (seed 133)", "-bugs stale-read"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q:\n%s", want, out)
		}
	}
	if b, err := os.ReadFile(viz); err != nil || !bytes.Contains(b, []byte("<html")) {
		t.Fatalf("visualization not saved: %v", err)
	}
}

func TestControllerStory(t *testing.T) {
	story, err := runSim(t, "-controller", "-seed", "2", "-ops", "14")
	if err != nil {
		t.Fatalf("run: %v\n%s", err, story)
	}
	for _, want := range []string{
		"the shard controller, with 64 shards", "14 operations in all (join, leave, query)",
		"makes configuration 1 (shards per group: g", "SNAPSHOT of its configurations",
		"accepts c", "Safety:    OK", "Shards:    configuration ", "go run ./cmd/quorum-sim -controller -seed 3",
	} {
		if !strings.Contains(story, want) {
			t.Errorf("output has no %q:\n%s", want, story)
		}
	}
	if strings.Contains(story, "put(") || strings.Contains(story, "key-value") {
		t.Errorf("the shard controller's story mentions the key-value store:\n%s", story)
	}
}

func TestControllerCheck(t *testing.T) {
	out, err := runSim(t, "-controller", "-seed", "7", "-check")
	if err != nil {
		t.Fatalf("-check on correct code: %v\n%s", err, out)
	}
	for _, want := range []string{"controller profile", "All nodes made the same", "one copy of the shard controller", "RESULT: PASS"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q:\n%s", want, out)
		}
	}
	// A failing run is explained and can be replayed, whichever way the
	// controller was asked for.
	for _, args := range [][]string{{"-controller"}, {"-profile", "chaos", "-controller"}} {
		out, err := runSim(t, append(args, "-seed", "1", "-check", "-bugs", "unstable-rebalance")...)
		if !errors.Is(err, errFail) {
			t.Fatalf("%v with a planted bug: %v, want a failure\n%s", args, err, out)
		}
		if !strings.Contains(out, "disagree on configuration") {
			t.Errorf("%v: the output does not say what the planted bug broke:\n%s", args, out)
		}
		_, replay, _ := strings.Cut(out, "Replay: go run ./cmd/quorum-sim ")
		replay, _, _ = strings.Cut(replay, "\n")
		if again, err := runSim(t, strings.Fields(replay)...); !errors.Is(err, errFail) || again != out {
			t.Errorf("the replay command of %v, %q, printed something else (%v)", args, replay, err)
		}
	}
}

func TestShardedStory(t *testing.T) {
	args := []string{"-data-groups", "2", "-seed", "10", "-ops", "8"}
	story, err := runSim(t, args...)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, story)
	}
	for _, want := range []string{
		"Simulating a shard controller and 2 data groups, of 3 Raft nodes each, for 300 ticks with seed 10 (story profile)",
		"8 operations in all (put, get, append, delete), each sent to the group they think owns the key",
		"64, divided over the groups g1 to g2. 2 admins (a1, ...) add and remove groups, up to g3",
		"in every cluster, the leader crashes every 100 ticks",
		"goes by configuration 1 ", "  Leaders:   controller, term 1: n", "             g2, term 1: n",
		"requests reached a group that does not own the key, and were refused",
		"  Shards:    in use is configuration 1 (shards per group: g1 32, g2 32)", "groups stay on 1 until data can move",
		"  Data:      g1 stores k", "             g2 stores k", "Every group served and stored only the keys of its own shards",
		"go run ./cmd/quorum-sim -data-groups 2 -seed 11",
	} {
		if !strings.Contains(story, want) {
			t.Errorf("output has no %q:\n%s", want, story)
		}
	}
	if again, _ := runSim(t, args...); again != story {
		t.Error("the same seed printed a different story")
	}
	short, err := runSim(t, "-data-groups", "2", "-seed", "10", "-ticks", "20")
	if err != nil || !strings.Contains(short, "no group ever joined") || !strings.Contains(short, "Safety:    OK") {
		t.Errorf("a run that ends before anything happens: %v\n%s", err, short)
	}
}

func TestShardedCheck(t *testing.T) {
	out, err := runSim(t, "-data-groups", "3", "-seed", "7", "-check")
	if err != nil {
		t.Fatalf("-check on correct code: %v\n%s", err, out)
	}
	for _, want := range []string{"sharded profile", "the data groups refused ", "The shard controller's nodes made the same",
		"Every data group served and stored only the keys of its own shards", "one copy of the data and of the shard controller", "RESULT: PASS"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q:\n%s", want, out)
		}
	}
	// A failing run is explained and can be replayed, whichever way it was
	// asked for.
	for _, args := range [][]string{{"-data-groups", "3"}, {"-profile", "sharded"}, {"-profile", "check", "-data-groups", "2"}} {
		viz := filepath.Join(t.TempDir(), "viz.html")
		out, err := runSim(t, append(args, "-seed", "1", "-check", "-bugs", "serve-unowned", "-viz", viz)...)
		if !errors.Is(err, errFail) {
			t.Fatalf("%v with a planted bug: %v, want a failure\n%s", args, err, out)
		}
		for _, want := range []string{"SAFETY VIOLATION (Shard Ownership)", "belongs to g", "Linearizability (Porcupine): FAIL", "Two groups that both serve a key"} {
			if !strings.Contains(out, want) {
				t.Errorf("%v: output has no %q:\n%s", args, want, out)
			}
		}
		_, replay, _ := strings.Cut(out, "Replay: go run ./cmd/quorum-sim ")
		replay, _, _ = strings.Cut(replay, "\n")
		if again, err := runSim(t, append(strings.Fields(replay), "-viz", viz)...); !errors.Is(err, errFail) || again != out {
			t.Errorf("the replay command of %v, %q, printed something else (%v)", args, replay, err)
		}
	}
}

func TestFlags(t *testing.T) {
	if out, err := runSim(t, "-help"); err != nil || !strings.Contains(out, "-profile") {
		t.Fatalf("-help = %v\n%s", err, out)
	}
	for _, args := range [][]string{{"-bogus"}, {"extra"}, {"-ticks", "0"}, {"-ops", "-1"}, {"-profile", "nope"}, {"-bugs", "no-such-bug"}} {
		if _, err := runSim(t, args...); !errors.Is(err, errUsage) {
			t.Errorf("run(%q) = %v, want a usage error", args, err)
		}
	}
	if _, err := runSim(t, "-drop", "2"); err == nil || errors.Is(err, errUsage) {
		t.Errorf("run(-drop 2) = %v, want an invalid-settings error", err)
	}
}

func TestPercent(t *testing.T) {
	for in, want := range map[float64]string{0: "0%", 0.05: "5%", 0.2: "20%", 0.025: "2.5%", 1: "100%"} {
		if got := percent(in); got != want {
			t.Errorf("percent(%v) = %q, want %q", in, got, want)
		}
	}
}
