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
	args := []string{"-data-groups", "3", "-seed", "7", "-ops", "10"}
	story, err := runSim(t, args...)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, story)
	}
	for _, want := range []string{
		"Simulating a shard controller and 3 data groups, of 3 Raft nodes each, for 600 ticks with seed 7 (story profile)",
		"10 operations in all (put, get, append, delete), each sent to the group they think owns the key",
		"64, divided over the groups g1 to g3. 2 admins (a1, ...) add and remove groups, so shards",
		"in every cluster, the leader crashes every 250 ticks",
		"goes by configuration 1 ", "goes by configuration 2 ", " stops serving shard ", " has all of shard ", " deletes its copy of shard ",
		"SHUT DOWN for good", "NEW SERVERS start",
		"  Leaders:   controller, term 1: n", "             g2, term 1: n", "             g3, term 1: n",
		"requests reached a group that did not serve the key, and were refused",
		" moved to another group, ", " of them with data; 1 group(s) shut down for good after they had left", "             the newest is configuration ",
		"  Data:      g1 is still busy with configuration ", "             g3 has finished configuration ", " and stores k", " and stores nothing",
		"No shard was ever served by two groups, and nothing got lost when one moved",
		"(Left out: ", "go run ./cmd/quorum-sim -data-groups 3 -seed 8",
	} {
		if !strings.Contains(story, want) {
			t.Errorf("output has no %q", want)
		}
	}
	if strings.Contains(story, "operator sends groups()") {
		t.Error("the story is full of routine questions")
	}
	if t.Failed() {
		t.Log(story)
	}
	if again, _ := runSim(t, args...); again != story {
		t.Error("the same seed printed a different story")
	}
	if all, err := runSim(t, append(args, "-events")...); err != nil || !strings.Contains(all, "operator sends groups()") || len(all) < len(story)*5/4 {
		t.Errorf("-events does not show everything: %d bytes, the story has %d (%v)", len(all), len(story), err)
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
	for _, want := range []string{"sharded profile", "shards moved to another group,", " of them with data. Groups refused ", "The shard controller's nodes made the same",
		"No shard was ever served by two groups, and whenever", "one copy of the data and of the shard controller", "RESULT: PASS"} {
		if !strings.Contains(out, want) {
			t.Errorf("output has no %q:\n%s", want, out)
		}
	}
	// A failing run is explained and can be replayed, whichever way it was
	// asked for.
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{[]string{"-data-groups", "3", "-bugs", "serve-unowned"}, []string{"SAFETY VIOLATION (Shard Ownership)", "Linearizability (Porcupine): FAIL", "Two groups that both serve a key"}},
		{[]string{"-profile", "sharded", "-bugs", "serve-after-handoff"}, []string{"SAFETY VIOLATION (Shard Ownership)", "but nobody serves shard"}},
		{[]string{"-profile", "sharded", "-bugs", "lose-retry-records"}, []string{"SAFETY VIOLATION (No Data Lost)", "it does not know the clients' latest requests"}},
		{[]string{"-data-groups", "3", "-bugs", "delete-too-early"}, []string{"SAFETY VIOLATION (No Data Lost)", "but no other group has all of it"}},
		{[]string{"-profile", "check", "-data-groups", "2", "-bugs", "serve-unowned"}, []string{"SAFETY VIOLATION (Shard Ownership)"}},
	} {
		viz := filepath.Join(t.TempDir(), "viz.html")
		out, err := runSim(t, append(tc.args, "-seed", "1", "-check", "-viz", viz)...)
		if !errors.Is(err, errFail) {
			t.Fatalf("%v: %v, want a failure\n%s", tc.args, err, out)
		}
		for _, want := range tc.want {
			if !strings.Contains(out, want) {
				t.Errorf("%v: output has no %q:\n%s", tc.args, want, out)
			}
		}
		_, replay, _ := strings.Cut(out, "Replay: go run ./cmd/quorum-sim ")
		replay, _, _ = strings.Cut(replay, "\n")
		if again, err := runSim(t, append(strings.Fields(replay), "-viz", viz)...); !errors.Is(err, errFail) || again != out {
			t.Errorf("the replay command of %v, %q, printed something else (%v)", tc.args, replay, err)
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
