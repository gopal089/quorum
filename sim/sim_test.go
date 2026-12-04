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
// node (even a majority), the leader crashed every 40 ticks, clients
// writing often, and at most 2 entries per AppendEntries so replication
// happens in many small, interleaved steps.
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
		WriteRate:        0.3,
		MaxEntriesPerMsg: 2,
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

// TestSafetyUnderChaos runs 1,000 chaotic clusters with clients writing,
// then reports each Raft safety property as its own subtest:
//
//   - Election Safety: at most one leader per term, one vote per node per term.
//   - Log Matching: same index and term means identical logs up to there.
//     Checked on every saved entry, and again at the end by comparing every
//     pair of logs.
//   - Leader Completeness: every committed entry is in every later leader's
//     log. Checked whenever a node becomes leader.
//   - State Machine Safety: no two nodes apply different commands at one
//     index. Checked on every apply, and again at the end: each node's
//     applied list must be a prefix of the others'.
func TestSafetyUnderChaos(t *testing.T) {
	seeds := 1000
	if testing.Short() {
		seeds = 100
	}
	t.Run("chaos", func(t *testing.T) { checkSafety(t, chaos, seeds) })
	t.Run("leader-churn", func(t *testing.T) { checkSafety(t, leaderChurn, seeds) })
}

// leaderChurn hunts for the Figure 8 problem: the leader crashes every 15
// ticks and comes back quickly, every AppendEntries carries one entry, and
// no message is lost, so leaders often get older entries onto a majority
// before their own term's no-op. A leader that broke the "only commit
// entries from your own term" rule is caught in about 1 of 20 seeds here,
// while the general chaos profile almost never sets up that situation.
func leaderChurn(seed int64) Config {
	c := chaos(seed)
	c.DropRate = 0
	c.LeaderCrashEvery = 15
	c.MinDowntime, c.MaxDowntime = 3, 20
	c.MaxEntriesPerMsg = 1
	c.WriteRate = 0.5
	return c
}

// checkSafety runs seeds clusters of the given profile and reports each
// safety property as a subtest.
func checkSafety(t *testing.T, profile func(int64) Config, seeds int) {

	type failure struct {
		seed int64
		msg  string
	}
	properties := []string{ElectionSafety, LogMatching, LeaderCompleteness, StateMachineSafety, Simulator}
	var (
		next     atomic.Int64
		mu       sync.Mutex
		failures = make(map[string][]failure) // property -> seeds that broke it
		total    struct {
			sync.Mutex
			Stats
			contested, committed int
		}
		wg sync.WaitGroup
	)
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for {
				seed := next.Add(1)
				if seed > int64(seeds) {
					return
				}
				s, err := New(profile(seed))
				if err != nil {
					t.Error(err)
					return
				}
				s.Run(chaosTicks)

				report := func(property, problem, upTo string) {
					mu.Lock()
					defer mu.Unlock()
					failures[property] = append(failures[property], failure{seed, fmt.Sprintf(
						"seed %d: %s\nreplay: %s\nevents up to the problem:\n%s",
						seed, problem, replayHint(s.Config(), chaosTicks), tail(upTo, 40))})
				}
				seen := make(map[string]bool)
				for _, v := range s.Violations() {
					if !seen[v.Property] {
						seen[v.Property] = true
						report(v.Property, v.String(), eventsUntil(s, v))
					}
				}
				if p := prefixProblem(s); p != "" && !seen[StateMachineSafety] {
					report(StateMachineSafety, p, s.EventLog())
				}
				if p := logMatchingProblem(s); p != "" && !seen[LogMatching] {
					report(LogMatching, p, s.EventLog())
				}

				st := s.Stats()
				total.Lock()
				total.Elections += st.Elections
				total.Crashes += st.Crashes
				total.Writes += st.Writes
				total.Truncated += st.Truncated
				total.contested += contestedTerms(s.Events())
				total.committed += len(s.appliedAt)
				total.Unlock()
			}
		})
	}
	wg.Wait()

	for _, property := range properties {
		t.Run(strings.ReplaceAll(property, " ", ""), func(t *testing.T) {
			fs := failures[property]
			if len(fs) == 0 {
				return
			}
			slices.SortFunc(fs, func(a, b failure) int { return int(a.seed - b.seed) })
			t.Fatalf("%d of %d seeds broke %s. First one:\n%s", len(fs), seeds, property, fs[0].msg)
		})
	}
	t.Logf("%d seeds: %d elections, %d crashes, %d contested terms, %d client writes, %d entries committed, %d conflicting entries deleted",
		seeds, total.Elections, total.Crashes, total.contested, total.Writes, total.committed, total.Truncated)

	// Make sure the runs were actually hard. Without competing candidates a
	// double vote could not cause two leaders, and without deleted
	// conflicting entries the log repair code was never exercised.
	if total.contested < seeds/2 || total.Truncated < seeds/2 || total.Writes < seeds*20 {
		t.Fatalf("the chaos settings are too gentle to prove anything")
	}
}

// prefixProblem describes a node whose applied commands are not a prefix of
// the longest applied list, or returns "".
func prefixProblem(s *Sim) string {
	var longest []AppliedEntry
	var longestID uint64
	for _, sn := range s.nodes {
		if len(sn.applied) > len(longest) {
			longest, longestID = sn.applied, sn.id
		}
	}
	for _, sn := range s.nodes {
		for i, e := range sn.applied {
			if e != longest[i] {
				return fmt.Sprintf("n%d applied %+v at position %d, but n%d applied %+v", sn.id, e, i, longestID, longest[i])
			}
		}
	}
	return ""
}

// logMatchingProblem compares every pair of saved logs: wherever both have
// an entry with the same index and term, everything up to it must match.
func logMatchingProblem(s *Sim) string {
	for i, a := range s.nodes {
		for _, b := range s.nodes[i+1:] {
			n := min(len(a.disk.entries), len(b.disk.entries))
			for j := range n {
				if a.disk.entries[j].Term == b.disk.entries[j].Term && a.disk.hashes[j] != b.disk.hashes[j] {
					return fmt.Sprintf("n%d and n%d both have entry %d from term %d but different logs before it",
						a.id, b.id, j+1, a.disk.entries[j].Term)
				}
			}
		}
	}
	return ""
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

// convergeBound is the most ticks TestConvergesAfterChaosStops allows for
// every node to hold, commit and apply the same log once the chaos stops.
// Measured over 5,000 seeds of the chaos config: median 36 ticks, 99.9%
// within 102, slowest 129. (Restarted nodes first need a leader: an
// election alone can take 100+ ticks; see electionBound.)
const convergeBound = 300

// TestConvergesAfterChaosStops runs 300 ticks of chaos, then stops it (no
// more drops, crashes or writes; crashed nodes restart) and checks that all
// five nodes end up with the same log, fully committed and applied.
func TestConvergesAfterChaosStops(t *testing.T) {
	seeds := 300
	if testing.Short() {
		seeds = 50
	}
	slowest, total := 0, 0
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := chaos(seed)
		cfg.CalmAt = 300
		s := mustNew(t, cfg)
		s.Run(cfg.CalmAt)
		if !s.RunUntil(s.Converged, convergeBound) {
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

// TestCrashedNodeCatchesUp crashes a follower, writes 200 entries while it
// is down, restarts it, and checks that it receives and applies all of them.
func TestCrashedNodeCatchesUp(t *testing.T) {
	const writes, bound = 200, 300
	slowest := 0
	for seed := int64(1); seed <= 20; seed++ {
		s := mustNew(t, Config{Seed: seed, DropRate: 0.05, WriteRate: 0.9, MaxWrites: writes})
		if !s.RunUntil(func() bool { _, _, ok := s.Leader(); return ok }, electionBound) {
			t.Fatalf("seed %d: no leader", seed)
		}
		leader, _, _ := s.Leader()
		follower := leader%5 + 1
		s.Crash(follower)
		missedFrom := len(s.Log(follower))
		if !s.RunUntil(func() bool { return s.Stats().Writes == writes }, 5000) {
			t.Fatalf("seed %d: only %d writes done", seed, s.Stats().Writes)
		}
		s.Run(20)
		if err := s.Restart(follower); err != nil {
			t.Fatal(err)
		}
		start := s.Now()
		if !s.RunUntil(s.Converged, bound) {
			t.Fatalf("seed %d: n%d did not catch up within %d ticks: has %d entries\nreplay: %s",
				seed, follower, bound, len(s.Log(follower)), replayHint(s.Config(), s.Now()))
		}
		if missed := len(s.Log(follower)) - missedFrom; missed < writes {
			t.Fatalf("seed %d: n%d only missed %d entries; the test is not testing catch-up", seed, follower, missed)
		}
		if got := len(s.Applied(follower)); got != len(s.Log(follower)) {
			t.Fatalf("seed %d: n%d applied %d of %d entries", seed, follower, got, len(s.Log(follower)))
		}
		slowest = max(slowest, s.Now()-start)
	}
	t.Logf("a follower that missed %d+ entries caught up within %d ticks at worst (bound %d)", writes, slowest, bound)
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

func TestRestartKeepsSavedStateOnly(t *testing.T) {
	s := mustNew(t, Config{Seed: 3, WriteRate: 0.5, MaxWrites: 10})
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
	s := mustNew(t, Config{Seed: 42, LeaderCrashEvery: 100, WriteRate: 0.1, MaxWrites: 8})
	s.Run(220)
	log := s.EventLog()
	for _, want := range []string{
		"becomes a candidate for term 1", "votes for", "becomes LEADER", "adds a no-op",
		"a client asks leader", "saves entr", "COMMITS", "crashes", "restarts",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("event log has no %q:\n%s", want, log)
		}
	}
}

func TestConfigArgsRoundTrip(t *testing.T) {
	want := chaos(99).withDefaults()
	want.CalmAt, want.MaxWrites = 300, 25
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
		{WriteRate: 2},
		{MinDelay: 5, MaxDelay: 2},
		{MinDowntime: 9, MaxDowntime: 3},
		{LeaderCrashEvery: -1},
		{MaxDown: 6},
		{CalmAt: -1},
		{MaxEntriesPerMsg: -1},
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
