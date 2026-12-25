package sim

import (
	"cmp"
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

var allProperties = []string{ElectionSafety, LogMatching, LeaderCompleteness, StateMachineSafety, Rebalancing, ShardOwnership, NoDataLost, Linearizability, Simulator, Panic}

// TestMain lets the garbage collector wait for longer. The simulator makes a
// lot of garbage and keeps little, so with the usual setting it spends a
// third of its time on cleaning up after itself.
func TestMain(m *testing.M) {
	debug.SetGCPercent(400)
	os.Exit(m.Run())
}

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

// firstSeed is the first seed a suite test runs: $QUORUM_SIM_FIRST_SEED if
// set, otherwise 1. The weekly CI job sets it so that each week tests seeds
// no earlier week has run, instead of repeating 1..N.
func firstSeed(t *testing.T) int64 {
	v := os.Getenv("QUORUM_SIM_FIRST_SEED")
	if v == "" {
		return 1
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 1 {
		t.Fatalf("QUORUM_SIM_FIRST_SEED=%q is not a positive number", v)
	}
	return n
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
	sim      Simulation
	problems []problem
	lin      checker.Result
}

// runOne does one simulated run and checks everything the suite checks:
// the referee's safety properties, two end-of-run cross checks, and the
// linearizability of the clients' history. A panic is a failure too.
func runOne(p Profile, cfg Config) (o outcome) {
	o.profile, o.cfg = p.Name, cfg
	defer func() {
		if r := recover(); r != nil {
			o.problems = append(o.problems, problem{Panic, fmt.Sprintf("%v\n%s", r, debug.Stack())})
		}
	}()
	s, err := Start(cfg)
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
	for _, c := range s.Clusters() {
		if d := prefixProblem(c); d != "" && !seen[StateMachineSafety] {
			o.problems = append(o.problems, problem{StateMachineSafety, d})
		}
		if d := logMatchingProblem(c); d != "" && !seen[LogMatching] {
			o.problems = append(o.problems, problem{LogMatching, d})
		}
	}
	if sharded, ok := s.(*Sharded); ok && !seen[NoDataLost] {
		if lost := sharded.LostData(); lost != "" {
			o.problems = append(o.problems, problem{NoDataLost, "at the end of the run, " + lost})
		}
	}
	o.lin = s.CheckLinearizable(time.Minute)
	if !o.lin.Linearizable {
		what := "the shard controller"
		if len(o.lin.BadKeys) > 0 {
			what = fmt.Sprintf("the data (keys %s)", strings.Join(o.lin.BadKeys, ", "))
		}
		o.problems = append(o.problems, problem{Linearizability, fmt.Sprintf(
			"the clients' history of %d operations cannot be explained by a single copy of %s", o.lin.Operations, what)})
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

// save writes the run's replay command, problems and event log into dir,
// and for a linearizability failure Porcupine's HTML visualization too. It
// returns the files written.
func (o outcome) save(dir string) ([]string, error) {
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
	} else {
		fmt.Fprintf(&b, "\n(the event log was not kept: run the replay command to see it)\n")
	}
	files := []string{base + ".txt"}
	if o.sim != nil && o.broke(Linearizability) {
		html := base + ".html"
		if err := o.lin.Visualize(html); err != nil {
			fmt.Fprintf(&b, "\nno visualization: %v\n", err)
		} else {
			files = append(files, html)
		}
	}
	if err := os.WriteFile(files[0], []byte(b.String()), 0o644); err != nil {
		return nil, fmt.Errorf("save seed %d: %w", o.cfg.Seed, err)
	}
	return files, nil
}

// broke reports whether the run broke property.
func (o outcome) broke(property string) bool {
	return slices.ContainsFunc(o.problems, func(p problem) bool { return p.property == property })
}

// lastEvents is the end of the run's event log, if it was kept.
func (o outcome) lastEvents(n int) string {
	if o.sim == nil {
		return "(not kept)"
	}
	return tail(o.sim.EventLog(), n)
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
	st.Snapshots += s.Snapshots
	st.Installs += s.Installs
	st.Repeated += s.Repeated
	st.Configs += s.Configs
	st.WrongGroup += s.WrongGroup
	st.LateRefusals += s.LateRefusals
	st.Moves += s.Moves
	st.DataMoves += s.DataMoves
	st.Recognised += s.Recognised
	st.Retired += s.Retired
	for _, c := range o.sim.Clusters() {
		st.contested += contestedTerms(c.Events())
	}
	st.checked += o.lin.Operations
	if o.lin.TimedOut {
		st.timeouts++
	}
}

func (st *suiteTotals) String() string {
	s := fmt.Sprintf("%d elections, %d contested terms, %d crashes (%d power cuts), %d partitions, %d conflicting entries deleted, %d snapshots taken, %d installed from a leader, %d client operations (%d with unknown outcome), %d checked for linearizability, %d checks timed out, %d repeated requests in the logs",
		st.Elections, st.contested, st.Crashes, st.PowerCuts, st.Partitions, st.Truncated, st.Snapshots, st.Installs, st.Ops, st.OpsUnknown, st.checked, st.timeouts, st.Repeated)
	if st.Configs > 0 {
		s += fmt.Sprintf(", %d shard configurations made", st.Configs)
	}
	if st.WrongGroup > 0 {
		s += fmt.Sprintf(", %d requests refused by the wrong group (%d of them only when their turn in the log came), %d shards moved (%d with data), %d retried requests recognised by a shard's new owner, %d groups shut down for good after they had left",
			st.WrongGroup, st.LateRefusals, st.Moves, st.DataMoves, st.Recognised, st.Retired)
	}
	return s
}

// runSuite runs n seeds of profile p, starting at first, in parallel and
// returns the failing runs, grouped by the property they broke.
func runSuite(t *testing.T, p Profile, first int64, n int) (map[string][]outcome, *suiteTotals) {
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
				i := next.Add(1)
				if i > int64(n) {
					return
				}
				seed := first + i - 1
				o := runOne(p, p.Config(seed))
				totals.add(o)
				if len(o.problems) == 0 {
					continue
				}
				mu.Lock()
				addFailure(failures, o)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return failures, totals
}

// maxSavedPerProperty caps how many failing runs are saved per property, so
// a bug that breaks every seed of a 100,000-seed run does not write 100,000
// files. Every failing seed is still listed in failing-seeds.txt.
const maxSavedPerProperty = 20

// keepFullRuns is how many failing runs per property keep their event log
// and history, which saving needs. Later ones keep only their seed and
// problems, so a bug that breaks most of a 100,000-seed run cannot fill the
// memory. Seeds are handed out in order, so the runs kept in full are (all
// but certainly) the lowest failing seeds: the ones reported and saved.
const keepFullRuns = 5 * maxSavedPerProperty

// addFailure files a failing run under every property it broke.
func addFailure(failures map[string][]outcome, o outcome) {
	full := false
	for _, pr := range o.problems {
		full = full || len(failures[pr.property]) < keepFullRuns
	}
	if !full {
		o.sim = nil
		o.lin = checker.Result{Linearizable: o.lin.Linearizable, Operations: o.lin.Operations, BadKeys: o.lin.BadKeys}
	}
	for _, pr := range o.problems {
		failures[pr.property] = append(failures[pr.property], o)
	}
}

// reportByProperty makes one subtest per property, failing with the first
// (lowest) failing seed, and saves the failing runs into the failure folder.
func reportByProperty(t *testing.T, failures map[string][]outcome, seeds int) {
	for _, property := range allProperties {
		t.Run(strings.ReplaceAll(property, " ", ""), func(t *testing.T) {
			fs := failures[property]
			if len(fs) == 0 {
				return
			}
			slices.SortFunc(fs, func(a, b outcome) int { return cmp.Compare(a.cfg.Seed, b.cfg.Seed) })
			first := fs[0]
			var saved string
			if dir, err := failureDir(); err != nil {
				saved = fmt.Sprintf("nothing saved: %v", err)
			} else if files, err := saveFailures(dir, property, fs); err != nil {
				saved = fmt.Sprintf("could not save the failing runs: %v", err)
			} else {
				saved = fmt.Sprintf("saved the first %d in %s (failing-seeds.txt there lists all of them); the first one is in %s",
					min(len(fs), maxSavedPerProperty), dir, strings.Join(files, " and "))
			}
			t.Fatalf("%d of %d seeds broke %s. First one:\n%s\n%s\nlast events:\n%s",
				len(fs), seeds, property, first.summary(), saved, first.lastEvents(25))
		})
	}
}

// saveFailures saves the first maxSavedPerProperty failing runs of a
// property into dir (replay command, event log, Porcupine's view), appends
// every failing seed with its replay command to dir/failing-seeds.txt, and
// returns the files the first run was saved to.
func saveFailures(dir, property string, fs []outcome) ([]string, error) {
	var first []string
	for i, o := range fs[:min(len(fs), maxSavedPerProperty)] {
		files, err := o.save(dir)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			first = files
		}
	}
	f, err := os.OpenFile(filepath.Join(dir, "failing-seeds.txt"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("list the failing seeds: %w", err)
	}
	for _, o := range fs {
		fmt.Fprintf(f, "%-20s %-14s seed %-8d %s\n", property, o.profile, o.cfg.Seed, o.replay())
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("list the failing seeds: %w", err)
	}
	return first, nil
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
	seeds, first := seedCount(t, 1000), firstSeed(t)
	for _, name := range []string{"chaos", "leader-churn"} {
		p, _ := ProfileByName(name)
		t.Run(name, func(t *testing.T) {
			failures, totals := runSuite(t, p, first, seeds)
			reportByProperty(t, failures, seeds)
			t.Logf("%d seeds (%d to %d): %s", seeds, first, first+int64(seeds)-1, totals)
			// Make sure the runs were actually hard: competing candidates,
			// conflicting entries to repair, snapshots to install, and
			// clients at work. (These profiles are so harsh that clients
			// finish only about ten operations a run; the check profile is
			// the one that stresses linearizability. Conflicting entries
			// are rarer since reads stopped going into the log and PreVote
			// stopped needless elections.)
			if totals.contested < seeds/2 || totals.Truncated < seeds/4 || totals.Ops < seeds*5 || totals.Installs < seeds/2 {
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
	seeds, first := seedCount(t, 1000), firstSeed(t)
	p, _ := ProfileByName("check")
	failures, totals := runSuite(t, p, first, seeds)
	reportByProperty(t, failures, seeds)
	t.Logf("%d seeds (%d to %d): %s", seeds, first, first+int64(seeds)-1, totals)
	if totals.Partitions < seeds || totals.PowerCuts < seeds/2 || totals.Ops < seeds*50 || totals.Installs < seeds {
		t.Fatalf("the check settings are too gentle to prove anything: %s", totals)
	}
}

// TestShardController runs the controller profile (1,000 seeds by default):
// the shard controller instead of the key-value store, with five clients
// adding, removing and reading groups while the network splits, nodes crash
// and power cuts hit. On top of Raft's properties it checks every
// configuration on every node:
//
//   - State Machine Safety: every node makes the same configurations and
//     remembers the same requests.
//   - Rebalancing: each configuration follows from the one before it by the
//     rules: one group more or less, shards spread evenly, as few of them
//     moved as possible.
//   - Linearizability: the clients' history, checked by Porcupine. This is
//     what a request carried out twice would break.
func TestShardController(t *testing.T) {
	seeds, first := seedCount(t, 1000), firstSeed(t)
	p, _ := ProfileByName("controller")
	failures, totals := runSuite(t, p, first, seeds)
	reportByProperty(t, failures, seeds)
	t.Logf("%d seeds (%d to %d): %s", seeds, first, first+int64(seeds)-1, totals)
	if totals.Partitions < seeds || totals.PowerCuts < seeds/2 || totals.Installs < seeds/2 ||
		totals.Configs < seeds*20 || totals.Repeated < seeds*5 {
		t.Fatalf("the controller settings are too gentle to prove anything: %s", totals)
	}
}

// TestShardedQuorum runs the sharded profile (1,000 seeds by default): a
// shard controller and three data groups, with crashes, power cuts and
// partitions in each of the four clusters, and between them. Admins add and
// remove groups all the time, so shards are always on the move, and clients
// have to find them. Groups that have left are shut down as soon as the
// shard controller allows it, lose their disks, and come back empty. On top
// of what is checked in every single cluster:
//
//   - Shard Ownership: every group goes through the configurations in order,
//     exactly as the shard controller made them, one move at a time. It
//     serves only shards that are its own, and never two groups serve one.
//   - No Data Lost: whoever gets a shard gets everything in it, retry records
//     included. The old copy is not deleted before that. Checked at every
//     step, and once more at the end.
//   - Linearizability: all groups together answer like one copy of the data,
//     whichever groups a client had to try, and nothing is carried out twice.
//     The shard controller's answers are checked as well.
func TestShardedQuorum(t *testing.T) {
	seeds, first := seedCount(t, 1000), firstSeed(t)
	p, _ := ProfileByName("sharded")
	failures, totals := runSuite(t, p, first, seeds)
	reportByProperty(t, failures, seeds)
	t.Logf("%d seeds (%d to %d): %s", seeds, first, first+int64(seeds)-1, totals)
	if totals.Partitions < seeds*10 || totals.PowerCuts < seeds || totals.Installs < seeds || totals.Ops < seeds*50 ||
		totals.WrongGroup < seeds*20 || totals.LateRefusals < seeds/4 || totals.Configs < seeds*5 || totals.Repeated < seeds*3 ||
		totals.DataMoves < seeds*5 || totals.Recognised < seeds/5 || totals.Retired < seeds/3 {
		t.Fatalf("the sharded settings are too gentle to prove anything: %s", totals)
	}
}

// TestPlantedBugsAreCaught switches on each planted bug in turn and runs
// the suite (chaos, leader-churn and check profiles, seed after seed) until
// something fails. Every bug must be caught; a suite that passes with a
// planted bug is not testing what it claims to. A bug in the shard
// controller can only show in the controller profile, and one in the data
// groups in the sharded profile. A run that was caught must also go the same
// way again, or its seed would be of no use.
func TestPlantedBugsAreCaught(t *testing.T) {
	t.Parallel()
	const maxSeeds = 300
	dir, err := failureDir()
	if err != nil {
		t.Fatalf("no folder to save the caught runs in: %v", err)
	}
	for _, b := range bugs.All() {
		suite := []string{"chaos", "leader-churn", "check"}
		switch b {
		case bugs.UnstableRebalance:
			suite = []string{"controller"}
		case bugs.ServeUnowned, bugs.ServeAfterHandoff, bugs.LoseRetryRecords, bugs.DeleteTooEarly:
			suite = []string{"sharded"}
		}
		t.Run(b.String(), func(t *testing.T) {
			t.Parallel()
			for seed := int64(1); seed <= maxSeeds; seed++ {
				for _, name := range suite {
					p, _ := ProfileByName(name)
					cfg := p.Config(seed)
					cfg.Bugs = b
					o := runOne(p, cfg)
					if len(o.problems) == 0 {
						continue
					}
					if again := runOne(p, cfg); again.sim.EventLog() != o.sim.EventLog() {
						t.Errorf("seed %d (%s profile) does not replay: a second run went differently", seed, name)
					}
					files, err := o.save(dir)
					if err != nil {
						t.Errorf("save the caught run: %v", err)
					}
					t.Logf("planted bug %q (%s) caught on seed %d (%s profile) by %s:\n  %s\n  saved: %s",
						b, b.Describe(), seed, name, o.problems[0].property, firstLine(o.problems[0].detail), strings.Join(files, ", "))
					return
				}
			}
			t.Fatalf("planted bug %q (%s) was NOT caught in %d seeds of %v", b, b.Describe(), maxSeeds, suite)
		})
	}
}

// prefixProblem describes two nodes that applied different commands at the
// same index, or returns "". Each node's applied list covers the entries
// after the snapshot its state machine started from.
func prefixProblem(s *Sim) string {
	type at struct {
		e    AppliedEntry
		node uint64
	}
	seen := make(map[uint64]at)
	for _, sn := range s.nodes {
		for _, e := range sn.applied {
			first, ok := seen[e.Index]
			if !ok {
				seen[e.Index] = at{e, sn.id}
				continue
			}
			if first.e != e {
				return fmt.Sprintf("n%d applied %+v at index %d, but n%d applied %+v", sn.id, e, e.Index, first.node, first.e)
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
			lo := max(a.disk.snap.Index, b.disk.snap.Index) + 1
			hi := min(a.disk.lastIndex(), b.disk.lastIndex())
			for j := lo; j <= hi; j++ {
				if a.disk.term(j) == b.disk.term(j) && a.disk.hashes[j-1] != b.disk.hashes[j-1] {
					return fmt.Sprintf("n%d and n%d both have entry %d from term %d but different logs before it",
						a.id, b.id, j, a.disk.term(j))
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

// TestFailureBookkeeping checks how failing runs are kept and saved: only
// the first keepFullRuns of each property keep their event log and history,
// a run stays whole while any property it broke has room, and runs without
// their event log are still saved and listed with their replay command.
func TestFailureBookkeeping(t *testing.T) {
	p, _ := ProfileByName("check")
	failing := func(seed int64, properties ...string) outcome {
		o := outcome{profile: p.Name, cfg: p.Config(seed), sim: &Sim{}}
		for _, prop := range properties {
			o.problems = append(o.problems, problem{prop, "what went wrong with " + prop})
		}
		return o
	}
	failures := make(map[string][]outcome)
	last := int64(keepFullRuns + 5)
	for seed := int64(1); seed < last; seed++ {
		addFailure(failures, failing(seed, LogMatching))
	}
	addFailure(failures, failing(last, LogMatching, Panic)) // Panic still has room
	fs := failures[LogMatching]
	if len(fs) != int(last) || len(failures[Panic]) != 1 {
		t.Fatalf("kept %d Log Matching and %d Panic failures, want %d and 1", len(fs), len(failures[Panic]), last)
	}
	for _, o := range fs {
		wantWhole := o.cfg.Seed <= keepFullRuns || o.cfg.Seed == last
		if whole := o.sim != nil; whole != wantWhole {
			t.Errorf("seed %d kept whole = %v, want %v", o.cfg.Seed, whole, wantWhole)
		}
	}

	dir := t.TempDir()
	stripped := fs[keepFullRuns : keepFullRuns+2]
	files, err := saveFailures(dir, LogMatching, stripped)
	if err != nil {
		t.Fatalf("saveFailures: %v", err)
	}
	want := filepath.Join(dir, fmt.Sprintf("check-seed-%d.txt", keepFullRuns+1))
	if len(files) != 1 || files[0] != want {
		t.Fatalf("saved %q, want just %q", files, want)
	}
	txt, err := os.ReadFile(want)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{stripped[0].replay(), "what went wrong with " + LogMatching, "event log was not kept"} {
		if !strings.Contains(string(txt), s) {
			t.Errorf("%s has no %q:\n%s", want, s, txt)
		}
	}
	list, err := os.ReadFile(filepath.Join(dir, "failing-seeds.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if lines := strings.Split(strings.TrimSpace(string(list)), "\n"); len(lines) != 2 ||
		!strings.Contains(lines[1], stripped[1].replay()) {
		t.Errorf("failing-seeds.txt =\n%s\nwant one line per failing seed, with its replay command", list)
	}
}
