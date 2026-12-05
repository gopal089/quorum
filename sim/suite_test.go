package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/internal/bugs"
)

// Linearizability and Panic join the referee's properties as things a run
// can break.
const (
	Linearizability = "Linearizability"
	Panic           = "Panic"
)

var allProperties = []string{ElectionSafety, LogMatching, LeaderCompleteness, StateMachineSafety, Linearizability, Simulator, Panic}

// seedCount is how many seeds a suite test runs: $QUORUM_SIM_SEEDS if set
// (the weekly CI job sets 100000), otherwise def, or a tenth of it with
// -short.
func seedCount(t *testing.T, def int) int {
	if v := os.Getenv("QUORUM_SIM_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatalf("QUORUM_SIM_SEEDS=%q is not a positive number", v)
		}
		return n
	}
	if testing.Short() {
		return max(1, def/10)
	}
	return def
}

// failureDir is where failing runs are saved: $QUORUM_SIM_FAILURES if set
// (CI uploads it), otherwise a new folder in the system's temp directory,
// kept after the test so the files can be opened.
var failureDir = sync.OnceValues(func() (string, error) {
	if dir := os.Getenv("QUORUM_SIM_FAILURES"); dir != "" {
		return dir, os.MkdirAll(dir, 0o755)
	}
	return os.MkdirTemp("", "quorum-sim-failures-")
})

type problem struct{ property, detail string }

// outcome is one simulated run and everything found wrong with it.
type outcome struct {
	profile  string
	cfg      Config
	sim      *Sim
	problems []problem
	lin      checker.Result
}

// runOne runs one simulated cluster and checks everything the suite checks:
// the referee's safety properties, two end-of-run cross checks, and the
// linearizability of the clients' history. A panic is a failure too.
func runOne(p Profile, cfg Config) (o outcome) {
	o.profile, o.cfg = p.Name, cfg
	defer func() {
		if r := recover(); r != nil {
			o.problems = append(o.problems, problem{Panic, fmt.Sprintf("%v\n%s", r, debug.Stack())})
		}
	}()
	s, err := New(cfg)
	if err != nil {
		o.problems = append(o.problems, problem{Simulator, err.Error()})
		return o
	}
	o.sim = s
	s.Run(p.Ticks)

	seen := make(map[string]bool)
	for _, v := range s.Violations() {
		if !seen[v.Property] {
			seen[v.Property] = true
			o.problems = append(o.problems, problem{v.Property, v.String()})
		}
	}
	if d := prefixProblem(s); d != "" && !seen[StateMachineSafety] {
		o.problems = append(o.problems, problem{StateMachineSafety, d})
	}
	if d := logMatchingProblem(s); d != "" && !seen[LogMatching] {
		o.problems = append(o.problems, problem{LogMatching, d})
	}
	o.lin = checker.Check(s.History(), time.Minute)
	if !o.lin.Linearizable {
		o.problems = append(o.problems, problem{Linearizability, fmt.Sprintf(
			"the clients' history of %d operations cannot be explained by a single copy of the data (keys %s)",
			o.lin.Operations, strings.Join(o.lin.BadKeys, ", "))})
	}
	return o
}

// replay is the command that reruns and rechecks this exact run.
func (o outcome) replay() string {
	cmd := fmt.Sprintf("go run ./cmd/quorum-sim -profile %s -seed %d -check", o.profile, o.cfg.Seed)
	if o.cfg.Bugs != 0 {
		cmd += " -bugs " + o.cfg.Bugs.String()
	}
	return cmd
}

// save writes the run's problems and event log, and for a linearizability
// failure Porcupine's HTML visualization, into the failure folder.
func (o outcome) save() []string {
	dir, err := failureDir()
	if err != nil {
		return []string{"(could not create a folder for the failure: " + err.Error() + ")"}
	}
	base := filepath.Join(dir, fmt.Sprintf("%s-seed-%d", o.profile, o.cfg.Seed))
	if o.cfg.Bugs != 0 {
		base += "-" + o.cfg.Bugs.String()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "replay: %s\n\n", o.replay())
	for _, p := range o.problems {
		fmt.Fprintf(&b, "%s: %s\n", p.property, p.detail)
	}
	if o.sim != nil {
		fmt.Fprintf(&b, "\nevents:\n%s", o.sim.EventLog())
	}
	files := []string{base + ".txt"}
	if err := os.WriteFile(files[0], []byte(b.String()), 0o644); err != nil {
		files[0] = "(could not write " + files[0] + ": " + err.Error() + ")"
	}
	if !o.lin.Linearizable {
		html := base + ".html"
		if err := o.lin.Visualize(html); err == nil {
			files = append(files, html)
		}
	}
	return files
}

func (o outcome) summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s profile, seed %d", o.profile, o.cfg.Seed)
	for _, p := range o.problems {
		fmt.Fprintf(&b, "\n  %s: %s", p.property, firstLine(p.detail))
	}
	fmt.Fprintf(&b, "\n  replay: %s", o.replay())
	return b.String()
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// suiteTotals adds up what the runs did, to show the tests were not idle.
type suiteTotals struct {
	sync.Mutex
	Stats
	contested int
	checked   int // operations checked for linearizability
	timeouts  int // histories Porcupine gave up on
}

func (st *suiteTotals) add(o outcome) {
	if o.sim == nil {
		return
	}
	s := o.sim.Stats()
	st.Lock()
	defer st.Unlock()
	st.Elections += s.Elections
	st.Crashes += s.Crashes
	st.PowerCuts += s.PowerCuts
	st.Partitions += s.Partitions
	st.Truncated += s.Truncated
	st.Ops += s.Ops
	st.OpsUnknown += s.OpsUnknown
	st.contested += contestedTerms(o.sim.Events())
	st.checked += o.lin.Operations
	if o.lin.TimedOut {
		st.timeouts++
	}
}

func (st *suiteTotals) String() string {
	return fmt.Sprintf("%d elections, %d contested terms, %d crashes (%d power cuts), %d partitions, %d conflicting entries deleted, %d client operations (%d with unknown outcome), %d checked for linearizability, %d checks timed out",
		st.Elections, st.contested, st.Crashes, st.PowerCuts, st.Partitions, st.Truncated, st.Ops, st.OpsUnknown, st.checked, st.timeouts)
}

// runSuite runs seeds 1..n of profile p in parallel and returns the failing
// runs, grouped by the property they broke.
func runSuite(t *testing.T, p Profile, n int) (map[string][]outcome, *suiteTotals) {
	failures := make(map[string][]outcome)
	totals := &suiteTotals{}
	var (
		next atomic.Int64
		mu   sync.Mutex
		wg   sync.WaitGroup
	)
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for {
				seed := next.Add(1)
				if seed > int64(n) {
					return
				}
				o := runOne(p, p.Config(seed))
				totals.add(o)
				if len(o.problems) == 0 {
					continue
				}
				mu.Lock()
				for _, pr := range o.problems {
					failures[pr.property] = append(failures[pr.property], o)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return failures, totals
}

// reportByProperty makes one subtest per property, failing with the first
// (lowest) failing seed, whose files it saves.
func reportByProperty(t *testing.T, failures map[string][]outcome, seeds int) {
	for _, property := range allProperties {
		t.Run(strings.ReplaceAll(property, " ", ""), func(t *testing.T) {
			fs := failures[property]
			if len(fs) == 0 {
				return
			}
			slices.SortFunc(fs, func(a, b outcome) int { return int(a.cfg.Seed - b.cfg.Seed) })
			first := fs[0]
			files := first.save()
			t.Fatalf("%d of %d seeds broke %s. First one:\n%s\nsaved: %s\nlast events:\n%s",
				len(fs), seeds, property, first.summary(), strings.Join(files, ", "), tail(first.sim.EventLog(), 25))
		})
	}
}

// TestSafetyUnderChaos runs the chaos and leader-churn profiles (1,000
// seeds each by default) and reports each property as its own subtest:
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
//   - Linearizability: the clients' history, checked by Porcupine.
func TestSafetyUnderChaos(t *testing.T) {
	seeds := seedCount(t, 1000)
	for _, name := range []string{"chaos", "leader-churn"} {
		p, _ := ProfileByName(name)
		t.Run(name, func(t *testing.T) {
			failures, totals := runSuite(t, p, seeds)
			reportByProperty(t, failures, seeds)
			t.Logf("%d seeds: %s", seeds, totals)
			// Make sure the runs were actually hard: competing candidates,
			// conflicting entries to repair, and clients at work. (These
			// profiles are so harsh that clients finish only about ten
			// operations a run; the check profile is the one that stresses
			// linearizability.)
			if totals.contested < seeds/2 || totals.Truncated < seeds/2 || totals.Ops < seeds*5 {
				t.Fatalf("the %s settings are too gentle to prove anything: %s", name, totals)
			}
		})
	}
}

// TestLinearizable runs the check profile (1,000 seeds by default): five
// clients on three keys while the network splits, nodes crash and power
// cuts hit, and checks every history with Porcupine as well as every
// safety property. A failing run is saved (event log, and Porcupine's
// HTML view of the history) and its seed printed with a replay command.
func TestLinearizable(t *testing.T) {
	seeds := seedCount(t, 1000)
	p, _ := ProfileByName("check")
	failures, totals := runSuite(t, p, seeds)
	reportByProperty(t, failures, seeds)
	t.Logf("%d seeds: %s", seeds, totals)
	if totals.Partitions < seeds || totals.PowerCuts < seeds/2 || totals.Ops < seeds*50 {
		t.Fatalf("the check settings are too gentle to prove anything: %s", totals)
	}
}

// TestPlantedBugsAreCaught switches on each planted bug in turn and runs
// the suite (chaos, leader-churn and check profiles, seed after seed) until
// something fails. Every bug must be caught; a suite that passes with a
// planted bug is not testing what it claims to.
func TestPlantedBugsAreCaught(t *testing.T) {
	const maxSeeds = 300
	suite := []string{"chaos", "leader-churn", "check"}
	for _, b := range bugs.All() {
		t.Run(b.String(), func(t *testing.T) {
			for seed := int64(1); seed <= maxSeeds; seed++ {
				for _, name := range suite {
					p, _ := ProfileByName(name)
					cfg := p.Config(seed)
					cfg.Bugs = b
					o := runOne(p, cfg)
					if len(o.problems) == 0 {
						continue
					}
					files := o.save()
					t.Logf("planted bug %q (%s) caught on seed %d (%s profile) by %s:\n  %s\n  saved: %s",
						b, b.Describe(), seed, name, o.problems[0].property, firstLine(o.problems[0].detail), strings.Join(files, ", "))
					return
				}
			}
			t.Fatalf("planted bug %q (%s) was NOT caught in %d seeds of %v", b, b.Describe(), maxSeeds, suite)
		})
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
