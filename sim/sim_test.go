package sim

import (
	"flag"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/raft"
)

// tail returns the last n lines of s.
func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = append([]string{fmt.Sprintf("... (%d earlier events)", len(lines)-n)}, lines[len(lines)-n:]...)
	}
	return strings.Join(lines, "\n")
}

func mustNew(t testing.TB, cfg Config) *Sim {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func mustStart(t testing.TB, cfg Config) Simulation {
	t.Helper()
	s, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// replayHint is the command that reproduces a run of cfg with the story
// profile and every setting given as a flag.
func replayHint(cfg Config, ticks int) string {
	return fmt.Sprintf("go run ./cmd/quorum-sim %s -ticks %d", strings.Join(cfg.Args(), " "), ticks)
}

// electionBound is the most ticks the liveness test allows for electing a
// new leader after the old one crashes. Timers are random, so no bound is a
// mathematical guarantee. Measured over 100,000 leader crashes (5% message
// loss, election timeout 10-20 ticks): median 17 ticks, 99.99% within 97,
// slowest 121. The test uses fixed seeds, so it is deterministic, not flaky.
const electionBound = 200

// TestLiveness crashes the leader again and again and checks that the
// remaining majority always elects a new leader within electionBound ticks.
func TestLiveness(t *testing.T) {
	t.Parallel()
	seeds := 300
	if testing.Short() {
		seeds = 50
	}
	slowest, total, rounds := 0, 0, 0
	for seed := int64(1); seed <= int64(seeds); seed++ {
		s := mustNew(t, Config{Seed: seed, DropRate: 0.05})
		fail := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d: %s\nreplay: %s\n%s", seed, fmt.Sprintf(format, args...),
				replayHint(s.Config(), s.Now()), tail(s.EventLog(), 40))
		}
		hasLeader := func() bool { _, _, ok := s.Leader(); return ok }
		if !s.RunUntil(hasLeader, electionBound) {
			fail("no first leader within %d ticks", electionBound)
		}
		for round := range 5 {
			old, oldTerm, _ := s.Leader()
			s.Crash(old)
			start := s.Now()
			newLeader := func() bool {
				_, term, ok := s.Leader()
				return ok && term > oldTerm
			}
			if !s.RunUntil(newLeader, electionBound) {
				fail("round %d: no new leader within %d ticks of crashing n%d", round, electionBound, old)
			}
			took := s.Now() - start
			slowest = max(slowest, took)
			total += took
			rounds++
			if err := s.Restart(old); err != nil {
				t.Fatal(err)
			}
			s.Run(30) // let the old leader rejoin as a follower
		}
		if v := s.Violations(); len(v) > 0 {
			fail("safety violation: %v", v[0])
		}
	}
	t.Logf("%d leader crashes: new leader after %.1f ticks on average, %d at worst (bound %d)",
		rounds, float64(total)/float64(rounds), slowest, electionBound)
}

// convergeBound is the most ticks TestConvergesAfterChaosStops allows for
// every node to hold, commit and apply the same log once the chaos stops.
// Restarted and cut-off nodes first need a leader (an election alone can
// take 100+ ticks; see electionBound), and clients may still be finishing
// operations started before the calm.
const convergeBound = 400

// TestConvergesAfterChaosStops runs 300 ticks of chaos, then stops it (no
// more drops, crashes, partitions or new operations; crashed nodes restart)
// and checks that all five nodes end up with the same log, fully committed
// and applied, and the same key-value data.
func TestConvergesAfterChaosStops(t *testing.T) {
	t.Parallel()
	seeds := 300
	if testing.Short() {
		seeds = 50
	}
	slowest, total := 0, 0
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := ChaosConfig(seed)
		cfg.CalmAt = 300
		s := mustNew(t, cfg)
		s.Run(cfg.CalmAt)
		done := func() bool { return s.ClientsBusy() == 0 && s.Converged() }
		if !s.RunUntil(done, convergeBound) {
			t.Fatalf("seed %d: not converged %d ticks after the chaos stopped\nreplay: %s\n%s",
				seed, convergeBound, replayHint(s.Config(), s.Now()), tail(s.EventLog(), 30))
		}
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
		took := s.Now() - cfg.CalmAt
		slowest = max(slowest, took)
		total += took
	}
	t.Logf("%d seeds converged %.1f ticks after the chaos stopped on average, %d at worst (bound %d)",
		seeds, float64(total)/float64(seeds), slowest, convergeBound)
}

// TestCrashedNodeCatchesUp crashes a follower, lets clients run 200
// operations while it is down, restarts it, and checks that it receives and
// applies all of them.
func TestCrashedNodeCatchesUp(t *testing.T) {
	t.Parallel()
	const ops, bound = 200, 300
	slowest := 0
	for seed := int64(1); seed <= 20; seed++ {
		s := mustNew(t, Config{Seed: seed, DropRate: 0.05, Clients: 3, OpRate: 1, MaxOps: ops})
		if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
			t.Fatalf("seed %d: no leader", seed)
		}
		leader, _, _ := s.Leader()
		follower := leader%5 + 1
		s.Crash(follower)
		missedFrom := len(s.Log(follower))
		finished := func() bool { return s.Stats().Ops == ops && s.ClientsBusy() == 0 }
		if !s.RunUntil(finished, 5000) {
			t.Fatalf("seed %d: only %d operations done", seed, s.Stats().OpsDone)
		}
		if err := s.Restart(follower); err != nil {
			t.Fatal(err)
		}
		start := s.Now()
		if !s.RunUntil(s.Converged, bound) {
			t.Fatalf("seed %d: n%d did not catch up within %d ticks: has %d entries\nreplay: %s",
				seed, follower, bound, len(s.Log(follower)), replayHint(s.Config(), s.Now()))
		}
		// About 70% of the operations are writes; reads (ReadIndex) add no entries.
		if missed := len(s.Log(follower)) - missedFrom; missed < ops/2 {
			t.Fatalf("seed %d: n%d only missed %d entries; the test is not testing catch-up", seed, follower, missed)
		}
		if got := len(s.Applied(follower)); got != len(s.Log(follower)) {
			t.Fatalf("seed %d: n%d applied %d of %d entries", seed, follower, got, len(s.Log(follower)))
		}
		slowest = max(slowest, s.Now()-start)
	}
	t.Logf("a follower that missed most of %d operations caught up within %d ticks at worst (bound %d)", ops, slowest, bound)
}

// TestSameSeedSameRun runs each seed twice and expects identical histories.
func TestSameSeedSameRun(t *testing.T) {
	t.Parallel()
	histories := func(s Simulation) string {
		out := fmt.Sprint(s.Stats())
		if sharded, ok := s.(*Sharded); ok {
			out += fmt.Sprint(sharded.History(), sharded.Data())
		}
		for _, c := range s.Clusters() {
			out += fmt.Sprint(c.History(), c.ControllerHistory())
		}
		return out
	}
	for seed := int64(1); seed <= 20; seed++ {
		for _, profile := range []func(int64) Config{ChaosConfig, CheckConfig, ControllerConfig, ShardedConfig} {
			a, b := mustStart(t, profile(seed)), mustStart(t, profile(seed))
			a.Run(400)
			b.Run(400)
			if a.EventLog() != b.EventLog() {
				t.Fatalf("seed %d: two runs differ:\n--- first ---\n%s\n--- second ---\n%s",
					seed, tail(a.EventLog(), 20), tail(b.EventLog(), 20))
			}
			if histories(a) != histories(b) {
				t.Fatalf("seed %d: stats or client histories differ", seed)
			}
		}
	}
	a, b := mustNew(t, ChaosConfig(1)), mustNew(t, ChaosConfig(2))
	a.Run(400)
	b.Run(400)
	if a.EventLog() == b.EventLog() {
		t.Fatal("seeds 1 and 2 produced the same run; the seed is not being used")
	}
}

// TestNoLeaderWithoutMajority crashes three of five nodes. The two
// survivors keep trying but never elect anyone. Without PreVote each try is
// an election in a new term; with PreVote they only ever ask, find no
// majority willing, and stay in their term.
func TestNoLeaderWithoutMajority(t *testing.T) {
	for _, noPreVote := range []bool{true, false} {
		s := mustNew(t, Config{Seed: 7, NoPreVote: noPreVote})
		if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
			t.Fatal("no first leader")
		}
		leader, term, _ := s.Leader()
		s.Crash(leader)
		var survivors []uint64
		crashed := 1
		for id := uint64(1); id <= 5; id++ {
			if id != leader && crashed < 3 {
				s.Crash(id)
				crashed++
			} else if id != leader {
				survivors = append(survivors, id)
			}
		}
		mark := len(s.Events())
		preCandidates := 0
		for range 500 {
			s.Step()
			for _, id := range survivors {
				if st, _ := s.Status(id); st.Role == raft.PreCandidate {
					preCandidates++
				}
			}
		}
		if _, _, ok := s.Leader(); ok {
			t.Fatal("a leader was elected with only 2 of 5 nodes running")
		}
		campaigns := 0
		for _, e := range s.Events()[mark:] {
			if e.Kind == EvLeader {
				t.Fatalf("leader elected without a majority: %v", e)
			}
			if e.Kind == EvCampaign {
				campaigns++
			}
		}
		if noPreVote && campaigns == 0 {
			t.Fatal("without PreVote, the two survivors never even tried to elect a leader")
		}
		if !noPreVote {
			for _, id := range survivors {
				if st, _ := s.Status(id); st.Term != term {
					t.Fatalf("with PreVote, n%d moved from term %d to %d without a majority", id, term, st.Term)
				}
			}
			if campaigns != 0 || preCandidates == 0 {
				t.Fatalf("with PreVote: %d elections, %d pre-candidate ticks; want only pre-votes", campaigns, preCandidates)
			}
		}
	}
}

func TestRestartKeepsSavedStateOnly(t *testing.T) {
	s := mustNew(t, Config{Seed: 3, Clients: 2, OpRate: 0.5, MaxOps: 10})
	s.Run(200)
	for id := uint64(1); id <= 5; id++ {
		before, _ := s.Status(id)
		log := s.Log(id)
		s.Crash(id)
		if _, up := s.Status(id); up {
			t.Fatalf("n%d still running after Crash", id)
		}
		if len(s.Applied(id)) != 0 {
			t.Fatalf("n%d kept its applied commands through a crash", id)
		}
		if err := s.Restart(id); err != nil {
			t.Fatal(err)
		}
		after, _ := s.Status(id)
		if after.Term != before.Term || after.Vote != before.Vote || after.LastIndex != uint64(len(log)) {
			t.Fatalf("n%d: term/vote/log %d/%d/%d before crash, %d/%d/%d after restart",
				id, before.Term, before.Vote, len(log), after.Term, after.Vote, after.LastIndex)
		}
		if after.Role != raft.Follower {
			t.Fatalf("n%d restarted as %v, want follower", id, after.Role)
		}
	}
	s.Run(50)
	if !s.Converged() {
		t.Fatal("cluster did not converge after every node restarted")
	}
	if err := s.Restart(1); err == nil {
		t.Fatal("Restart of a running node succeeded")
	}
}

func TestEventsTellTheStory(t *testing.T) {
	s := mustNew(t, Config{Seed: 42, LeaderCrashEvery: 100, Clients: 2, OpRate: 0.1, MaxOps: 8, PartitionRate: 0.01})
	s.Run(300)
	log := s.EventLog()
	for _, want := range []string{
		"becomes a candidate for term 1", "votes for", "becomes LEADER", "adds a no-op",
		"client c1 sends", "to its log as entry", "saves entr", "COMMITS", "gets its answer",
		"crashes", "restarts", "NETWORK PARTITION", "whole again",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("event log has no %q:\n%s", want, log)
		}
	}
}

// TestReadsStayOutOfTheLog checks the story's lines about reads: a GET
// never shows up as a new log entry, unless reads are sent through the log.
func TestReadsStayOutOfTheLog(t *testing.T) {
	for _, logReads := range []bool{false, true} {
		cfg := CheckConfig(2)
		cfg.LogReads = logReads
		s := mustNew(t, cfg)
		s.Run(CheckTicks)
		reads, logged := 0, 0
		for _, e := range s.Events() {
			isRead := strings.Contains(e.Detail, "'s get(")
			switch {
			case e.Kind == EvRead && isRead:
				reads++
			case e.Kind == EvPropose && isRead:
				logged++
			case e.Kind == EvRead:
				t.Errorf("not a read: %v", e)
			}
		}
		if logReads && (reads > 0 || logged < 10) || !logReads && (reads < 10 || logged > 0) {
			t.Errorf("LogReads %v: %d reads were announced as reads and %d as log entries", logReads, reads, logged)
		}
	}
}

func TestConfigArgsRoundTrip(t *testing.T) {
	one := ChaosConfig(99).withDefaults()
	one.CalmAt, one.MaxOps, one.Bugs = 300, 25, bugs.DoubleVote|bugs.StaleRead
	one.Controller, one.Groups = true, 5
	many := ShardedConfig(98).withDefaults()
	many.Admins, many.AdminRate, many.GroupTimeout = 4, 0.25, 70
	for _, want := range []Config{one, many} {
		var got Config
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		got.RegisterFlags(fs)
		if err := fs.Parse(want.Args()); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("round trip through flags:\n got  %+v\n want %+v", got, want)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	for _, cfg := range []Config{
		{Nodes: 100},
		{DropRate: 1.5},
		{CrashRate: -0.1},
		{PowerCutRate: 2},
		{PartitionRate: -1},
		{OpRate: 1.1},
		{ClientCrashRate: 3},
		{MinDelay: 5, MaxDelay: 2},
		{MinDowntime: 9, MaxDowntime: 3},
		{MinPartition: 9, MaxPartition: 3},
		{LeaderCrashEvery: -1},
		{MaxDown: 6},
		{CalmAt: -1},
		{MaxEntriesPerMsg: -1},
		{Clients: -1},
		{RequestTimeout: 50, GiveUpAfter: 10},
		{Controller: true, Groups: -1},
		{AdminRate: 1.5},
		{DataGroups: -1},
		{DataGroups: 65},
		{DataGroups: 3, Groups: 2},
		{DataGroups: 2, Controller: true},
		{DataGroups: 2, Admins: -1},
		{DataGroups: 2, GroupTimeout: 5, RequestTimeout: 10},
	} {
		if _, err := Start(cfg); err == nil {
			t.Errorf("Start(%+v) succeeded, want an error", cfg)
		}
	}
	if _, err := New(Config{DataGroups: 2}); err == nil {
		t.Error("New made one cluster out of a sharded Quorum")
	}
	if _, err := NewSharded(Config{}); err == nil {
		t.Error("NewSharded made a sharded Quorum without data groups")
	}
}

func BenchmarkCheckRun(b *testing.B) {
	for i := int64(0); b.Loop(); i++ {
		s := mustNew(b, CheckConfig(i))
		s.Run(CheckTicks)
	}
}

func BenchmarkShardedRun(b *testing.B) {
	for i := int64(0); b.Loop(); i++ {
		s := mustNewSharded(b, ShardedConfig(i))
		s.Run(ShardedTicks)
	}
}

// TestHistoryRecordsTicks checks the history recorder: every operation has
// its client, what it asked and the answer it got, and when it started and
// ended in simulated ticks (a timestamp divided by stampsPerTick), with
// calls and returns in the order they happened.
func TestHistoryRecordsTicks(t *testing.T) {
	s := mustNew(t, CheckConfig(3))
	s.Run(CheckTicks)
	h := s.History()
	if len(h) < 50 {
		t.Fatalf("only %d operations recorded in %d ticks", len(h), CheckTicks)
	}
	answered := 0
	for i, op := range h {
		var client, seq int
		var sent int64
		if _, err := fmt.Sscanf(op.Note, "c%d request #%d, sent at tick %d", &client, &seq, &sent); err != nil {
			t.Fatalf("operation %d: note %q: %v", i, op.Note, err)
		}
		if op.Client != client-1 || op.Key == "" || op.Kind == 0 {
			t.Errorf("operation %d is incomplete: %+v", i, op)
		}
		if op.Call/stampsPerTick != sent {
			t.Errorf("%s: call stamp %d is not in tick %d", op.Note, op.Call, sent)
		}
		if i > 0 && op.Call <= h[i-1].Call {
			t.Errorf("%s: started at %d, not after the operation before it (%d)", op.Note, op.Call, h[i-1].Call)
		}
		if op.Unknown {
			continue
		}
		answered++
		_, after, _ := strings.Cut(op.Note, "answered at tick ")
		var got int64
		if _, err := fmt.Sscanf(after, "%d", &got); err != nil {
			t.Fatalf("%s: no answer tick: %v", op.Note, err)
		}
		if op.Return/stampsPerTick != got || op.Return <= op.Call {
			t.Errorf("%s: call %d, return %d; want the return after the call, in tick %d", op.Note, op.Call, op.Return, got)
		}
	}
	if answered < len(h)/2 {
		t.Fatalf("only %d of %d operations were answered", answered, len(h))
	}
}

// TestTimeoutIsUnknownOutcome cuts the cluster down to a minority while a
// client waits: the client gives up, and the history records the operation
// as having an unknown outcome, since it may or may not have taken effect.
func TestTimeoutIsUnknownOutcome(t *testing.T) {
	s := mustNew(t, Config{Seed: 5, Clients: 1, OpRate: 1, Keys: 1, RequestTimeout: 10, GiveUpAfter: 40})
	if !s.RunUntil(func() bool { return s.Stats().OpsDone > 0 }, 200) {
		t.Fatal("no operation was answered while the cluster was healthy")
	}
	for id := uint64(1); id <= 3; id++ {
		s.Crash(id)
	}
	s.Run(100)
	var gaveUp []string
	for _, op := range s.History() {
		if strings.Contains(op.Note, "given up at tick") {
			if !op.Unknown || op.Return != 0 {
				t.Errorf("%s: Unknown = %v, Return = %d; want an unknown outcome", op.Note, op.Unknown, op.Return)
			}
			gaveUp = append(gaveUp, op.Note)
		}
	}
	if len(gaveUp) == 0 || s.Stats().OpsUnknown != len(gaveUp) {
		t.Fatalf("gave up on %q, stats say %d", gaveUp, s.Stats().OpsUnknown)
	}
}

// TestIsolatedFollowerRejoinsQuietly: with PreVote, a follower cut off for a
// long time does not raise its term, so when it comes back the leader keeps
// its job and the cluster's term does not move. Without PreVote, it comes
// back with a higher term and forces a new election.
func TestIsolatedFollowerRejoinsQuietly(t *testing.T) {
	for _, noPreVote := range []bool{false, true} {
		disrupted := 0
		for seed := int64(1); seed <= 20; seed++ {
			s := mustNew(t, Config{Seed: seed, NoPreVote: noPreVote, NoCheckQuorum: noPreVote})
			if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
				t.Fatalf("seed %d: no leader", seed)
			}
			s.Run(20)
			leader, term, _ := s.Leader()
			follower := leader%5 + 1
			s.Isolate(follower, 200) // twenty election timeouts
			s.Run(200)
			st, _ := s.Status(follower)
			if !noPreVote && st.Term != term {
				t.Fatalf("seed %d: with PreVote the isolated n%d moved from term %d to %d", seed, follower, term, st.Term)
			}
			s.Run(50) // healed
			now, nowTerm, ok := s.Leader()
			if !ok {
				t.Fatalf("seed %d: no leader after healing", seed)
			}
			if now != leader || nowTerm != term {
				disrupted++
				if !noPreVote {
					t.Fatalf("seed %d: with PreVote, healing changed the leader from n%d (term %d) to n%d (term %d)",
						seed, leader, term, now, nowTerm)
				}
			}
		}
		if noPreVote && disrupted < 15 {
			t.Fatalf("without PreVote only %d of 20 rejoins disrupted the leader; the test shows nothing", disrupted)
		}
	}
}

// TestIsolatedLeaderStepsDown: with CheckQuorum, a leader cut off from
// everyone steps down within two election timeouts, while the others elect
// a new leader. Without it, it believes it leads until it hears otherwise.
func TestIsolatedLeaderStepsDown(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		for _, noCheck := range []bool{false, true} {
			s := mustNew(t, Config{Seed: seed, NoCheckQuorum: noCheck})
			if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
				t.Fatalf("seed %d: no leader", seed)
			}
			leader, _, _ := s.Leader()
			s.Isolate(leader, 100)
			s.Run(2 * s.Config().ElectionTick)
			st, _ := s.Status(leader)
			if stillLeads := st.Role == raft.Leader; stillLeads != noCheck {
				t.Fatalf("seed %d, CheckQuorum %v: two election timeouts after being cut off, n%d is %v",
					seed, !noCheck, leader, st.Role)
			}
		}
	}
}

// TestLogStaysBoundedInSim writes nonstop for thousands of ticks while
// messages are lost and nodes crash, and checks on every tick that no
// node's log, saved or in memory, grows past what snapshots allow.
func TestLogStaysBoundedInSim(t *testing.T) {
	t.Parallel()
	const every, keep = 20, 10
	for seed := int64(1); seed <= 5; seed++ {
		s := mustNew(t, Config{Seed: seed, Clients: 5, OpRate: 1, DropRate: 0.05, CrashRate: 0.005,
			SnapshotEvery: every, KeepEntries: keep})
		var most uint64
		for range 6000 {
			s.Step()
			for id := uint64(1); id <= 5; id++ {
				onDisk := uint64(len(s.Log(id)))
				inMemory := uint64(0)
				if st, up := s.Status(id); up {
					inMemory = st.LastIndex + 1 - st.FirstIndex
				}
				most = max(most, onDisk, inMemory)
			}
		}
		last := uint64(0)
		for id := uint64(1); id <= 5; id++ {
			if st, up := s.Status(id); up {
				last = max(last, st.LastIndex)
			}
		}
		// A snapshot follows once every entries are applied; until then a
		// node also holds the entries it kept and the ones not yet applied.
		if bound := uint64(3*every + keep); most > bound || last < 10*bound {
			t.Fatalf("seed %d: a log held %d entries (bound %d) while the cluster wrote %d", seed, most, bound, last)
		}
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
	}
}

// TestPowerCutsWhileSnapshotting snapshots after almost every entry while
// power cuts are frequent, so many hit a node in the middle of saving a
// snapshot, its own or one from the leader, either before the snapshot is
// written or right after, before the rest of its state. Every node must
// come back to a consistent state: no safety violation, the cluster
// converges, and the clients' history is linearizable. The first 100 seeds
// run the key-value store, the rest the shard controller.
func TestPowerCutsWhileSnapshotting(t *testing.T) {
	t.Parallel()
	cuts := 0
	for seed := int64(1); seed <= 140; seed++ {
		s := mustNew(t, Config{Seed: seed, Clients: 3, OpRate: 1, DropRate: 0.05, CrashRate: 0.01,
			PowerCutRate: 0.1, SnapshotEvery: 3, KeepEntries: 1, CalmAt: 800, Controller: seed > 100})
		s.Run(800)
		if !s.RunUntil(s.Converged, 600) {
			t.Fatalf("seed %d: did not converge after the chaos stopped\nreplay: %s", seed, replayHint(s.Config(), s.Now()))
		}
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, v[0], replayHint(s.Config(), s.Now()))
		}
		if r := s.CheckLinearizable(time.Minute); !r.Linearizable {
			t.Fatalf("seed %d: history not linearizable (keys %v)\nreplay: %s", seed, r.BadKeys, replayHint(s.Config(), s.Now()))
		}
		cuts += s.Stats().SnapshotPowerCuts
	}
	if cuts < 100 {
		t.Fatalf("only %d power cuts hit a snapshot being saved; the test shows little", cuts)
	}
	t.Logf("%d power cuts hit nodes while they saved a snapshot; every node recovered", cuts)
}
