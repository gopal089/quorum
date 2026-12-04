package sim

import (
	"flag"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gopal089/quorum/raft"
)

// chaos is a harsh configuration: a fifth of all messages lost, long and
// uneven delays (so messages arrive out of order), random crashes of any
// node (even a majority) and the leader crashed every 40 ticks.
func chaos(seed int64) Config {
	return Config{
		Seed:             seed,
		DropRate:         0.2,
		MinDelay:         1,
		MaxDelay:         6,
		CrashRate:        0.03,
		LeaderCrashEvery: 40,
		MinDowntime:      5,
		MaxDowntime:      40,
		MaxDown:          5,
	}
}

const chaosTicks = 500

// replayHint is the command that reproduces a run of cfg.
func replayHint(cfg Config, ticks int) string {
	return fmt.Sprintf("go run ./cmd/quorum-sim %s -ticks %d", strings.Join(cfg.Args(), " "), ticks)
}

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

// TestElectionSafety runs 1,000 chaotic clusters and checks that no term
// ever has two leaders and no node ever votes twice in one term.
func TestElectionSafety(t *testing.T) {
	seeds := 1000
	if testing.Short() {
		seeds = 100
	}

	type failure struct {
		seed int64
		msg  string
	}
	var (
		next      atomic.Int64
		mu        sync.Mutex
		failures  []failure
		elections atomic.Int64
		crashes   atomic.Int64
		contested atomic.Int64 // terms with two or more candidates
		wg        sync.WaitGroup
	)
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for {
				seed := next.Add(1)
				if seed > int64(seeds) {
					return
				}
				cfg := chaos(seed)
				s, err := New(cfg)
				if err != nil {
					t.Error(err)
					return
				}
				s.Run(chaosTicks)

				st := s.Stats()
				elections.Add(int64(st.Elections))
				crashes.Add(int64(st.Crashes))
				contested.Add(int64(contestedTerms(s.Events())))
				if v := s.Violations(); len(v) > 0 {
					mu.Lock()
					failures = append(failures, failure{seed, fmt.Sprintf(
						"seed %d: %s\nreplay: %s\nevents up to the violation:\n%s",
						seed, v[0], replayHint(s.Config(), chaosTicks), tail(eventsUntil(s, v[0]), 40))})
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()

	if len(failures) > 0 {
		slices.SortFunc(failures, func(a, b failure) int { return int(a.seed - b.seed) })
		t.Fatalf("%d of %d seeds broke safety. First one:\n%s", len(failures), seeds, failures[0].msg)
	}
	t.Logf("%d seeds: %d elections, %d crashes, %d terms with competing candidates, 0 violations",
		seeds, elections.Load(), crashes.Load(), contested.Load())

	// Make sure the runs were actually hard. If no term ever had two
	// candidates, a double-vote bug could never cause two leaders and this
	// test would prove nothing.
	if contested.Load() < int64(seeds) {
		t.Fatalf("only %d contested terms in %d seeds; the chaos settings are too gentle", contested.Load(), seeds)
	}
}

// contestedTerms counts terms in which at least two nodes campaigned.
func contestedTerms(events []Event) int {
	candidates := make(map[uint64]map[uint64]bool)
	for _, e := range events {
		if e.Kind == EvCampaign {
			if candidates[e.Term] == nil {
				candidates[e.Term] = make(map[uint64]bool)
			}
			candidates[e.Term][e.Node] = true
		}
	}
	n := 0
	for _, c := range candidates {
		if len(c) >= 2 {
			n++
		}
	}
	return n
}

// eventsUntil returns the event log up to and including e.
func eventsUntil(s *Sim, e Event) string {
	var b strings.Builder
	for _, ev := range s.Events() {
		b.WriteString(ev.String())
		b.WriteByte('\n')
		if ev.Kind == e.Kind && ev.Tick == e.Tick && ev.Detail == e.Detail {
			break
		}
	}
	return b.String()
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
	seeds := 300
	if testing.Short() {
		seeds = 50
	}
	slowest, total, rounds := 0, 0, 0
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := Config{Seed: seed, DropRate: 0.05}
		s := mustNew(t, cfg)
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

// TestSameSeedSameRun runs each seed twice and expects identical histories.
func TestSameSeedSameRun(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		a, b := mustNew(t, chaos(seed)), mustNew(t, chaos(seed))
		a.Run(chaosTicks)
		b.Run(chaosTicks)
		if a.EventLog() != b.EventLog() {
			t.Fatalf("seed %d: two runs differ:\n--- first ---\n%s\n--- second ---\n%s",
				seed, tail(a.EventLog(), 20), tail(b.EventLog(), 20))
		}
		if a.Stats() != b.Stats() {
			t.Fatalf("seed %d: stats differ: %+v vs %+v", seed, a.Stats(), b.Stats())
		}
	}

	a, b := mustNew(t, chaos(1)), mustNew(t, chaos(2))
	a.Run(chaosTicks)
	b.Run(chaosTicks)
	if a.EventLog() == b.EventLog() {
		t.Fatal("seeds 1 and 2 produced the same run; the seed is not being used")
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	s := mustNew(t, Config{Seed: 7})
	if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
		t.Fatal("no first leader")
	}
	leader, _, _ := s.Leader()
	s.Crash(leader)
	crashed := 1
	for id := uint64(1); crashed < 3; id++ {
		if id != leader {
			s.Crash(id)
			crashed++
		}
	}
	mark := len(s.Events())
	s.Run(500)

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
	if campaigns == 0 {
		t.Fatal("the two survivors never even tried to elect a leader")
	}
}

func TestRestartKeepsHardState(t *testing.T) {
	s := mustNew(t, Config{Seed: 3})
	if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
		t.Fatal("no leader")
	}
	for id := uint64(1); id <= 5; id++ {
		before, _ := s.Status(id)
		s.Crash(id)
		if _, up := s.Status(id); up {
			t.Fatalf("n%d still running after Crash", id)
		}
		if err := s.Restart(id); err != nil {
			t.Fatal(err)
		}
		after, _ := s.Status(id)
		if after.Term != before.Term || after.Vote != before.Vote {
			t.Fatalf("n%d: term/vote %d/%d before crash, %d/%d after restart",
				id, before.Term, before.Vote, after.Term, after.Vote)
		}
		if after.Role != raft.Follower {
			t.Fatalf("n%d restarted as %v, want follower", id, after.Role)
		}
	}
	if err := s.Restart(1); err == nil {
		t.Fatal("Restart of a running node succeeded")
	}
}

func TestEventsTellTheStory(t *testing.T) {
	s := mustNew(t, Config{Seed: 42, LeaderCrashEvery: 100})
	s.Run(150)
	log := s.EventLog()
	for _, want := range []string{"becomes a candidate for term 1", "votes for", "becomes LEADER", "crashes", "restarts"} {
		if !strings.Contains(log, want) {
			t.Errorf("event log has no %q:\n%s", want, log)
		}
	}
}

func TestConfigArgsRoundTrip(t *testing.T) {
	want := chaos(99).withDefaults()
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

func TestConfigValidation(t *testing.T) {
	for _, cfg := range []Config{
		{Nodes: 100},
		{DropRate: 1.5},
		{CrashRate: -0.1},
		{MinDelay: 5, MaxDelay: 2},
		{MinDowntime: 9, MaxDowntime: 3},
		{LeaderCrashEvery: -1},
		{MaxDown: 6},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("New(%+v) succeeded, want an error", cfg)
		}
	}
}

func BenchmarkChaosRun(b *testing.B) {
	for i := int64(0); b.Loop(); i++ {
		s := mustNew(b, chaos(i))
		s.Run(chaosTicks)
	}
}
