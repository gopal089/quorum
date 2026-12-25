package sim

import (
	"bytes"
	"strings"
	"testing"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/shard"
)

// TestControllerStory checks that the story of a run tells what the shard
// controller does.
func TestControllerStory(t *testing.T) {
	s := mustNew(t, Config{Seed: 6, Controller: true, Clients: 3, OpRate: 0.3, Groups: 4, SnapshotEvery: 10, LeaderCrashEvery: 100, MaxOps: 60})
	s.Run(600)
	log := s.EventLog()
	for _, want := range []string{
		"client c1 sends join(g", "to its log as entry", "COMMITS",
		"makes configuration 1 (shards per group: g", "joins and takes over 64 shards", "joins and takes over 32 shards",
		"leaves, and its ", "shards go to the others",
		"→ configuration ", "refused, the group already exists: group ", "refused, no such group: group ",
		"query(latest): a read, so it does not go into the log", "SNAPSHOT of its configurations",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("event log has no %q", want)
		}
	}
	if t.Failed() {
		t.Log(log)
	}
	if v := s.Violations(); len(v) > 0 {
		t.Fatal(v[0])
	}
}

// TestJoinsOfSeveralGroups checks that the runs of the controller profile
// contain what Config.MaxJoin is for: JOINs of two and three groups, and
// JOINs refused because another group has one of their servers.
func TestJoinsOfSeveralGroups(t *testing.T) {
	t.Parallel()
	found := make(map[string]int)
	for seed := int64(1); seed <= 20; seed++ {
		s := mustNew(t, ControllerConfig(seed))
		s.Run(CheckTicks)
		log := s.EventLog()
		for _, want := range []string{" join and take over ", "refused, the server belongs to another group: g", ", g"} {
			found[want] += strings.Count(log, want)
		}
		for _, cfg := range s.service.(*controllerService).configs {
			if err := cfg.Validate(); err != nil {
				t.Fatalf("seed %d: configuration %d: %v", seed, cfg.Num, err)
			}
		}
	}
	for want, n := range found {
		if n < 20 {
			t.Errorf("%q appears only %d times in 20 runs", want, n)
		}
	}
}

// TestControllersConverge stops the chaos after 300 ticks and expects every
// node to end up with the same configurations and the same session table.
func TestControllersConverge(t *testing.T) {
	t.Parallel()
	configs := uint64(0)
	for seed := int64(1); seed <= 150; seed++ {
		cfg := ControllerConfig(seed)
		cfg.CalmAt = 300
		s := mustNew(t, cfg)
		s.Run(cfg.CalmAt)
		if !s.RunUntil(func() bool { return s.ClientsBusy() == 0 && s.Converged() }, convergeBound) {
			t.Fatalf("seed %d: not converged %d ticks after the chaos stopped\nreplay: %s",
				seed, convergeBound, replayHint(s.Config(), s.Now()))
		}
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
		want := newestConfig(t, s, 1)
		for id := uint64(2); id <= 5; id++ {
			if got := newestConfig(t, s, id); !got.Equal(want) {
				t.Fatalf("seed %d: n%d has %v, n1 has %v", seed, id, got, want)
			}
		}
		configs += want.Num
	}
	if configs < 150*10 {
		t.Fatalf("only %d configurations were made in all runs; the test shows little", configs)
	}
}

func newestConfig(t *testing.T, s *Sim, id uint64) shard.Config {
	t.Helper()
	cfg, err := s.Controller(id).Query(shard.Latest)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// TestCrashedControllerCatchesUp keeps a node down while the others make
// many configurations and drop the log entries behind them. When it comes
// back it needs the leader's snapshot, and must then have every single
// configuration, the ones it slept through included.
func TestCrashedControllerCatchesUp(t *testing.T) {
	t.Parallel()
	for seed := int64(1); seed <= 20; seed++ {
		s := mustNew(t, Config{Seed: seed, Controller: true, DropRate: 0.05, Clients: 3, OpRate: 1, MaxOps: 200, SnapshotEvery: 10, KeepEntries: 5})
		if !s.RunUntil(func() bool { return s.Stats().Configs >= 3 }, 1000) {
			t.Fatalf("seed %d: no configurations", seed)
		}
		leader, _, _ := s.Leader()
		sleeper := leader%5 + 1
		s.Crash(sleeper)
		if !s.RunUntil(func() bool { return s.Stats().Ops == 200 && s.ClientsBusy() == 0 }, 5000) {
			t.Fatalf("seed %d: only %d operations done", seed, s.Stats().OpsDone)
		}
		if err := s.Restart(sleeper); err != nil {
			t.Fatal(err)
		}
		before := s.Stats().Installs
		if !s.RunUntil(s.Converged, 300) {
			t.Fatalf("seed %d: n%d did not catch up\nreplay: %s", seed, sleeper, replayHint(s.Config(), s.Now()))
		}
		if s.Stats().Installs == before {
			t.Fatalf("seed %d: n%d caught up without a snapshot; the test is too gentle", seed, sleeper)
		}
		newest := newestConfig(t, s, leader)
		if newest.Num < 40 {
			t.Fatalf("seed %d: only %d configurations", seed, newest.Num)
		}
		for num := range newest.Num + 1 {
			want, _ := s.Controller(leader).Query(num)
			if got, err := s.Controller(sleeper).Query(num); err != nil || !got.Equal(want) {
				t.Fatalf("seed %d: n%d has %v, %v; want %v", seed, sleeper, got, err, want)
			}
		}
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
	}
}

// TestQueriesThroughTheLog runs the controller profile with Config.LogReads,
// where a QUERY becomes a log entry instead of being answered with
// ReadIndex. The answers must be just as good.
func TestQueriesThroughTheLog(t *testing.T) {
	t.Parallel()
	logged := 0
	for seed := int64(1); seed <= 60; seed++ {
		cfg := ControllerConfig(seed)
		cfg.LogReads = true
		s := mustNew(t, cfg)
		s.Run(CheckTicks)
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
		if r := s.CheckLinearizable(0); !r.Linearizable {
			t.Fatalf("seed %d: the clients' history is not linearizable\nreplay: %s", seed, replayHint(s.Config(), s.Now()))
		}
		for _, e := range s.Events() {
			if e.Kind == EvPropose && strings.Contains(e.Detail, "'s query(") {
				logged++
			}
		}
	}
	if logged < 60 {
		t.Fatalf("only %d queries went through the log", logged)
	}
}

// TestRefereeJudgesConfigurations gives nodes wrong configurations and
// expects the referee to notice: a referee that never objects proves
// nothing.
func TestRefereeJudgesConfigurations(t *testing.T) {
	// A snapshot of a controller with configuration 1 (group 1 owns all) and
	// configuration 2 (group 2 has joined and owns the last n shards).
	snapshot := func(n int) []byte {
		b := []byte("QSC\x02\x02")
		b = append(b, bytes.Repeat([]byte{1}, shard.Count)...)
		b = append(b, "\x01\x01\x01\x01a"...) // one group: 1, with one server, "a"
		b = append(b, bytes.Repeat([]byte{1}, shard.Count-n)...)
		b = append(b, bytes.Repeat([]byte{2}, n)...)
		b = append(b, "\x02\x01\x01\x01a\x02\x01\x01b"...) // two groups
		b = append(b, 2, 1, 0, 2, 1)                       // both have finished what was there before them
		return append(b, 0)                                // no clients
	}
	give := func(s *Sim, id uint64, snap []byte) {
		t.Helper()
		if err := s.Controller(id).Restore(snap); err != nil {
			t.Fatal(err)
		}
		s.service.applied(s, s.nodes[id-1], true)
	}
	broken := func(s *Sim) string {
		var out []string
		for _, v := range s.Violations() {
			out = append(out, v.Property)
		}
		return strings.Join(out, ", ")
	}

	s := mustNew(t, Config{Seed: 1, Controller: true})
	give(s, 1, snapshot(32))
	give(s, 2, snapshot(32))
	if got := broken(s); got != "" {
		t.Fatalf("correct configurations broke %q", got)
	}
	give(s, 3, snapshot(31))
	if got := broken(s); got != StateMachineSafety {
		t.Fatalf("a node with another configuration 2 broke %q, want %q", got, StateMachineSafety)
	}

	s = mustNew(t, Config{Seed: 1, Controller: true})
	give(s, 1, snapshot(10))
	if got := broken(s); got != Rebalancing {
		t.Fatalf("shards spread 54 to 10 broke %q, want %q", got, Rebalancing)
	}
}

// TestServicesDoNotMix checks what the simulator offers for one service
// when it runs the other.
func TestServicesDoNotMix(t *testing.T) {
	ctl := mustNew(t, ControllerConfig(3))
	ctl.Run(200)
	if ctl.History() != nil || len(ctl.ControllerHistory()) == 0 || ctl.Store(1) != nil {
		t.Error("the shard controller's cluster has a key-value history or store, or no history of its own")
	}
	if err := ctl.StartOp(ctl.AddClient(), checker.Put, "k", "v"); err == nil {
		t.Error("a PUT was sent to the shard controller")
	}
	kv := mustNew(t, CheckConfig(3))
	kv.Run(200)
	if kv.ControllerHistory() != nil || len(kv.History()) == 0 || kv.Controller(1) != nil {
		t.Error("the key-value cluster has a shard controller or its history, or no history of its own")
	}
}
