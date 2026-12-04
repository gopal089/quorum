package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestDefaultRunTellsAStory(t *testing.T) {
	var out, errOut bytes.Buffer
	if err := run([]string{"-seed", "42"}, &out, &errOut); err != nil {
		t.Fatalf("run: %v\n%s", err, errOut.String())
	}
	story := out.String()
	for _, want := range []string{
		"Simulating 5 Raft nodes for 300 ticks with seed 42",
		"becomes a candidate for term 1",
		"votes for",
		"becomes LEADER",
		"crashes",
		"Safety:    OK",
	} {
		if !strings.Contains(story, want) {
			t.Errorf("output has no %q:\n%s", want, story)
		}
	}

	var again bytes.Buffer
	if err := run([]string{"-seed", "42"}, &again, &errOut); err != nil {
		t.Fatal(err)
	}
	if again.String() != story {
		t.Fatal("the same seed printed a different story")
	}
}

func TestWritesFlag(t *testing.T) {
	tests := []struct {
		args     []string
		want     []string
		dontWant []string
	}{
		{
			args: []string{"-seed", "42", "-writes", "20"},
			want: []string{"Clients:  20 writes", "a client asks leader", "saves entr", "COMMITS",
				"20 client writes added to a leader's log", "Data:      after applying"},
		},
		{
			args:     []string{"-seed", "42", "-writes", "0"},
			want:     []string{"Clients:  none"},
			dontWant: []string{"a client asks leader", "Log:"},
		},
		{
			// Replay commands from failing tests set the rate directly; -writes
			// must not override it.
			args: []string{"-seed", "42", "-write-rate", "1", "-max-writes", "3"},
			want: []string{"Clients:  3 writes", "3 client writes added"},
		},
	}
	for _, tc := range tests {
		var out, errOut bytes.Buffer
		if err := run(tc.args, &out, &errOut); err != nil {
			t.Fatalf("run(%q): %v\n%s", tc.args, err, errOut.String())
		}
		for _, w := range tc.want {
			if !strings.Contains(out.String(), w) {
				t.Errorf("run(%q): output has no %q", tc.args, w)
			}
		}
		for _, w := range tc.dontWant {
			if strings.Contains(out.String(), w) {
				t.Errorf("run(%q): output unexpectedly has %q", tc.args, w)
			}
		}
	}
}

func TestFlags(t *testing.T) {
	var out, errOut bytes.Buffer
	if err := run([]string{"-help"}, &out, &errOut); err != nil {
		t.Fatalf("-help: %v", err)
	}
	if !strings.Contains(errOut.String(), "-seed") {
		t.Fatalf("-help output does not mention -seed:\n%s", errOut.String())
	}
	for _, args := range [][]string{{"-bogus"}, {"extra"}, {"-ticks", "0"}, {"-writes", "-1"}} {
		if err := run(args, &out, &errOut); !errors.Is(err, errUsage) {
			t.Errorf("run(%q) = %v, want a usage error", args, err)
		}
	}
	if err := run([]string{"-drop", "2"}, &out, &errOut); err == nil {
		t.Error("run(-drop 2) succeeded, want an invalid config error")
	}
}

func TestPercent(t *testing.T) {
	for in, want := range map[float64]string{0: "0%", 0.05: "5%", 0.2: "20%", 0.025: "2.5%", 1: "100%"} {
		if got := percent(in); got != want {
			t.Errorf("percent(%v) = %q, want %q", in, got, want)
		}
	}
}
