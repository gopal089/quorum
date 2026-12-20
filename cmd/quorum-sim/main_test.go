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
