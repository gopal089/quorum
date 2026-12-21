package sim

import (
	"errors"
	"strings"
	"testing"

	"github.com/gopal089/quorum/checker"
)

func waitForLeader(t *testing.T, s *Sim) uint64 {
	t.Helper()
	if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, 300) {
		t.Fatal("no leader")
	}
	id, _, _ := s.Leader()
	return id
}

func newSim(t *testing.T, cfg Config) *Sim {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSplitLastsUntilHeal(t *testing.T) {
	s := newSim(t, Config{Seed: 5})
	old := waitForLeader(t, s)
	_, oldTerm, _ := s.Leader()
	group := []uint64{old, old%5 + 1}
	if err := s.Split(group); err != nil {
		t.Fatal(err)
	}
	if s.Reachable(old, (old+1)%5+1) || !s.Reachable(old, old%5+1) {
		t.Error("Split blocked the wrong links")
	}
	s.Run(500) // far longer than any random partition
	id, term, ok := s.Leader()
	if !ok || term <= oldTerm || id == group[0] || id == group[1] {
		t.Fatalf("after the split: leader n%d in term %d, %v; want one of the other three nodes in a term above %d", id, term, ok, oldTerm)
	}
	if !s.Partitioned() {
		t.Error("the split healed by itself")
	}
	s.Heal()
	s.Heal() // healing a whole network does nothing
	if s.Partitioned() || !s.RunUntil(s.Converged, 300) {
		t.Error("the cluster did not converge after Heal")
	}
	if got := strings.Count(s.EventLog(), "the network is whole again"); got != 1 {
		t.Errorf("recorded %d heal events, want 1", got)
	}
	for _, v := range s.Violations() {
		t.Error(v)
	}
}

func TestSplitNeedsTwoGroups(t *testing.T) {
	s := newSim(t, Config{Seed: 1})
	for _, group := range [][]uint64{nil, {9}, {1, 2, 3, 4, 5}} {
		if err := s.Split(group); err == nil {
			t.Errorf("Split(%v) succeeded", group)
		}
	}
}

func TestStartOp(t *testing.T) {
	s := newSim(t, Config{Seed: 3, Clients: 1})
	c := s.AddClient()
	if c != 2 {
		t.Fatalf("AddClient = %d, want 2", c)
	}
	run := func(kind checker.Kind, key, value string) checker.Operation {
		t.Helper()
		if err := s.StartOp(c, kind, key, value); err != nil {
			t.Fatal(err)
		}
		if err := s.StartOp(c, checker.Get, key, ""); !errors.Is(err, ErrClientBusy) {
			t.Fatalf("a second operation at once: %v, want ErrClientBusy", err)
		}
		if !s.RunUntil(func() bool { return s.ClientsBusy() == 0 }, 300) {
			t.Fatal("no answer")
		}
		h := s.History()
		return h[len(h)-1]
	}
	if op := run(checker.Get, "color", ""); op.Found {
		t.Errorf("read of a missing key: %+v", op)
	}
	run(checker.Put, "color", "blue")
	run(checker.Append, "color", "ish")
	if op := run(checker.Get, "color", ""); !op.Found || op.Output != "blueish" {
		t.Errorf("read %+v, want blueish", op)
	}
	run(checker.Delete, "color", "")
	if op := run(checker.Get, "color", ""); op.Found {
		t.Errorf("read of a deleted key: %+v", op)
	}

	// Refused without leaving a trace.
	before := len(s.History())
	for name, err := range map[string]error{
		"empty key":             s.StartOp(c, checker.Get, "", ""),
		"get with a value":      s.StartOp(c, checker.Get, "k", "v"),
		"unknown kind":          s.StartOp(c, 0, "k", ""),
		"unknown client":        s.StartOp(9, checker.Get, "k", ""),
		"a client of the sim's": s.StartOp(1, checker.Get, "k", ""),
	} {
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if len(s.History()) != before || s.ClientsBusy() != 0 {
		t.Error("a refused operation was recorded")
	}
	if r := checker.Check(s.History(), 0); !r.Linearizable || r.Operations != 6 {
		t.Errorf("check: %+v", r)
	}
}

func TestInFlight(t *testing.T) {
	s := newSim(t, Config{Seed: 2, MinDelay: 3, MaxDelay: 6})
	c := s.AddClient()
	if err := s.StartOp(c, checker.Put, "k", "v"); err != nil {
		t.Fatal(err)
	}
	fl := s.InFlight()
	if len(fl) != 1 || fl[0].IsRaft || fl[0].IsResponse || fl[0].Client != c || fl[0].From != 0 || fl[0].To == 0 {
		t.Fatalf("in flight: %+v, want the client's request", fl)
	}
	var raftSeen, responseSeen bool
	for range 200 {
		s.Step()
		var last uint64
		for _, f := range s.InFlight() {
			if f.Sent > s.Now() || f.At <= s.Now() || f.At-f.Sent < 3 || f.At-f.Sent > 6 || f.Seq <= last {
				t.Fatalf("tick %d: bad flight %+v", s.Now(), f)
			}
			last = f.Seq
			raftSeen = raftSeen || f.IsRaft && f.From == f.Raft.From && f.To == f.Raft.To
			responseSeen = responseSeen || f.IsResponse && f.Client == c && f.To == 0
		}
	}
	if !raftSeen || !responseSeen {
		t.Errorf("saw raft messages: %v, client answers: %v; want both", raftSeen, responseSeen)
	}
}

func TestEventsSince(t *testing.T) {
	s := newSim(t, StoryConfig(1))
	var got []Event
	for range 200 {
		s.Step()
		got = append(got, s.EventsSince(len(got))...)
	}
	all := s.Events()
	if len(got) != len(all) || len(all) == 0 {
		t.Fatalf("collected %d events, want %d", len(got), len(all))
	}
	for i := range all {
		if got[i].String() != all[i].String() {
			t.Fatalf("event %d: %v, want %v", i, got[i], all[i])
		}
	}
	if n := len(s.EventsSince(len(all) + 5)); n != 0 {
		t.Errorf("EventsSince past the end returned %d events", n)
	}
}
