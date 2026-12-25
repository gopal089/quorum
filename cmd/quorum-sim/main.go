package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
	"github.com/gopal089/quorum/sim"
)

func main() {
	err := run(os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		os.Exit(2)
	default:
		fmt.Fprintln(os.Stderr, "quorum-sim:", err)
		os.Exit(1)
	}
}

var (
	errUsage = errors.New("usage error")
	errFail  = errors.New("the run broke a safety property or linearizability")
)

// options are quorum-sim's own flags, beside the simulator's settings.
type options struct {
	profile string
	ticks   int
	ops     int
	check   bool
	events  bool
	viz     string
}

func registerOptions(fs *flag.FlagSet, o *options) {
	fs.StringVar(&o.profile, "profile", "", "named settings to start from: "+profileNames()+" (default story, or check with -check)")
	fs.IntVar(&o.ticks, "ticks", 0, "how many ticks to simulate (default: the profile's)")
	fs.IntVar(&o.ops, "ops", 10, "how many client operations the story profile runs")
	fs.IntVar(&o.ops, "writes", 10, "older name for -ops")
	fs.BoolVar(&o.check, "check", false, "check the run: Raft's safety properties and linearizability (Porcupine); print PASS or FAIL")
	fs.BoolVar(&o.events, "events", false, "print every event: with -check, and with -data-groups also the ones that the story leaves out")
	fs.StringVar(&o.viz, "viz", "", "where to save Porcupine's HTML view if linearizability fails (default: a file in the temp directory)")
}

func profileNames() string {
	var names []string
	for _, p := range sim.Profiles {
		names = append(names, p.Name)
	}
	return strings.Join(names, ", ")
}

// run simulates one cluster, or a whole sharded Quorum, and prints its
// story, or with -check, a verdict.
func run(args []string, stdout, stderr io.Writer) error {
	cfg, p, opts, err := parseFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	s, err := sim.Start(cfg)
	if err != nil {
		return err
	}
	cfg = s.Config() // with defaults filled in
	s.Run(opts.ticks)

	if opts.check {
		return printCheck(stdout, s, p, opts)
	}
	printHeader(stdout, cfg, p, opts.ticks)
	if sharded, ok := s.(*sim.Sharded); ok && !opts.events {
		story, left := sharded.Story()
		fmt.Fprint(stdout, story)
		fmt.Fprintf(stdout, "\n(Left out: %d events about shards without data on the move, and about questions to the shard\ncontroller. -events shows them too.)\n", left)
	} else {
		fmt.Fprint(stdout, s.EventLog())
	}
	printSummary(stdout, s, cfg)
	if len(s.Violations()) > 0 {
		return errFail
	}
	return nil
}

// parseFlags reads the command line in two passes: the first finds the
// profile and which flags were given; the second starts from the profile's
// settings and applies the given flags on top. So
// "-profile check -seed 7 -drop 0.3" means "the check settings, seed 7,
// but 30% message loss".
func parseFlags(args []string, stderr io.Writer) (sim.Config, sim.Profile, options, error) {
	var opts options
	var scratch sim.Config
	first := flag.NewFlagSet("quorum-sim", flag.ContinueOnError)
	first.SetOutput(stderr)
	registerOptions(first, &opts)
	scratch.RegisterFlags(first)
	if err := first.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return sim.Config{}, sim.Profile{}, opts, flag.ErrHelp
		}
		return sim.Config{}, sim.Profile{}, opts, errUsage
	}
	given := make(map[string]bool)
	first.Visit(func(f *flag.Flag) { given[f.Name] = true })
	if first.NArg() > 0 || opts.ops < 0 || (given["ticks"] && opts.ticks < 1) {
		fmt.Fprintln(stderr, "usage: quorum-sim [-profile name] [-seed N] [-ticks N] [-ops N] [-check] [flags]; see -help")
		return sim.Config{}, sim.Profile{}, opts, errUsage
	}

	name := opts.profile
	if name == "" {
		name = "story"
		if opts.check {
			name = "check"
			switch {
			case scratch.Controller:
				name = "controller"
			case scratch.DataGroups > 0:
				name = "sharded"
			}
		}
	}
	p, ok := sim.ProfileByName(name)
	if !ok {
		fmt.Fprintf(stderr, "unknown profile %q (known: %s)\n", name, profileNames())
		return sim.Config{}, sim.Profile{}, opts, errUsage
	}
	seed := int64(42)
	if given["seed"] {
		seed = scratch.Seed
	}
	cfg := p.Config(seed)
	if !given["ticks"] {
		opts.ticks = p.Ticks
	}
	if name == "story" && scratch.DataGroups > 0 {
		// There are several clusters to read about now, and it takes a while
		// until shards move. So the run is longer, and calmer.
		if !given["ticks"] {
			opts.ticks *= 2
		}
		cfg.LeaderCrashEvery, cfg.SnapshotEvery, cfg.KeepEntries = 250, 50, 5
	}
	if name == "story" && !given["op-rate"] && !given["max-ops"] && !given["clients"] {
		// Spread the operations over about the first two thirds of the run
		// (an operation waits while there is no leader), so the last ones
		// have time to finish.
		cfg.MaxOps = opts.ops
		if opts.ops == 0 {
			cfg.Clients = 0
		} else {
			cfg.OpRate = min(1, 1.5*float64(opts.ops)/float64(cfg.Clients*opts.ticks))
		}
	}

	second := flag.NewFlagSet("quorum-sim", flag.ContinueOnError)
	second.SetOutput(io.Discard)
	var ignored options
	registerOptions(second, &ignored)
	cfg.RegisterFlags(second)
	if err := second.Parse(args); err != nil {
		return sim.Config{}, sim.Profile{}, opts, errUsage
	}
	return cfg, p, opts, nil
}

// printCheck checks a finished run and prints the verdict.
func printCheck(w io.Writer, s sim.Simulation, p sim.Profile, opts options) error {
	cfg := s.Config()
	st := s.Stats()
	fmt.Fprintf(w, "Checking seed %d with the %s profile (%s), %d ticks.\n", cfg.Seed, p.Name, p.About, opts.ticks)
	if cfg.Bugs != 0 {
		fmt.Fprintf(w, "Planted bug: %s (%s).\n", cfg.Bugs, cfg.Bugs.Describe())
	}
	fmt.Fprintf(w, "\nWhat happened: %d elections, %d network partitions, %d crashes (%d of them power cuts),\n",
		st.Elections, st.Partitions, st.Crashes, st.PowerCuts)
	fmt.Fprintf(w, "and %d client operations: %d answered, %d given up on (outcome unknown).\n",
		st.Ops, st.OpsDone, st.OpsUnknown)
	if cfg.DataGroups > 0 {
		fmt.Fprintf(w, "The shard controller made %d configurations. Because of them, %d shards moved to another group,\n", st.Configs, st.Moves)
		fmt.Fprintf(w, "%d of them with data. Groups refused %d requests for shards that they did not serve, and\n", st.DataMoves, st.WrongGroup)
		fmt.Fprintf(w, "recognised %d retried requests that another group had carried out before the shard moved.\n", st.Recognised)
		fmt.Fprintf(w, "%d groups were shut down for good after they had left, and replaced by empty ones.\n", st.Retired)
	}
	fmt.Fprintln(w)
	if opts.events {
		fmt.Fprint(w, s.EventLog(), "\n")
	}

	failed := false
	lost := ""
	if sharded, ok := s.(*sim.Sharded); ok {
		lost = sharded.LostData()
	}
	if v := s.Violations(); len(v) > 0 {
		failed = true
		fmt.Fprintf(w, "Safety (Raft's guarantees, checked during the run): FAIL\n")
		for _, e := range v[:min(len(v), 5)] {
			fmt.Fprintf(w, "  %s\n", e)
		}
		if len(v) > 5 {
			fmt.Fprintf(w, "  ... and %d more\n", len(v)-5)
		}
	} else {
		fmt.Fprintf(w, "Safety (Raft's guarantees, checked during the run): PASS\n")
		fmt.Fprintf(w, "  Never two leaders in a term, logs always matched, every leader had every committed\n")
		fmt.Fprintf(w, "  entry, and every node applied the same commands in the same order.\n")
		if cfg.Controller {
			fmt.Fprintf(w, "  All nodes made the same %d shard configurations, each one evenly spread and with as\n", st.Configs)
			fmt.Fprintf(w, "  few shards moved as possible.\n")
		}
		if cfg.DataGroups > 0 {
			fmt.Fprintf(w, "  The shard controller's nodes made the same %d configurations, each one evenly spread\n", st.Configs)
			fmt.Fprintf(w, "  and with as few shards moved as possible.\n")
			fmt.Fprintf(w, "  Every group followed them in order. No shard was ever served by two groups, and whenever\n")
			fmt.Fprintf(w, "  one moved, everything in it moved, before the old copy was deleted.\n")
		}
	}
	if lost != "" {
		failed = true
		fmt.Fprintf(w, "\nData: FAIL\n  At the end of the run, %s.\n", lost)
	}

	res := s.CheckLinearizable(time.Minute)
	what, perKey := "the data", ", per key,"
	how := "(A read returning a value that a finished write had already replaced is one\n  way this happens.)"
	switch {
	case cfg.DataGroups > 0 && res.Linearizable:
		what = "the data and of the shard controller"
	case cfg.Controller || cfg.DataGroups > 0 && len(res.BadKeys) == 0:
		what, perKey = "the shard controller", ""
		how = "(Nodes that disagree on who owns a shard, or a retried join carried out\n  twice, are two ways this happens.)"
	case cfg.DataGroups > 0:
		how = "(Two groups that both serve a key, each with data of its own, are one way\n  this happens.)"
	}
	switch {
	case res.TimedOut:
		fmt.Fprintf(w, "\nLinearizability (Porcupine): UNKNOWN. The check took too long and gave up;\n")
		fmt.Fprintf(w, "  no violation was found, but none was ruled out either.\n")
	case res.Linearizable:
		fmt.Fprintf(w, "\nLinearizability (Porcupine): PASS\n")
		fmt.Fprintf(w, "  All %d operations can be explained by one copy of %s, changed one operation\n", res.Operations, what)
		fmt.Fprintf(w, "  at a time, each at some moment between its request and its answer.\n")
	default:
		failed = true
		fmt.Fprintf(w, "\nLinearizability (Porcupine): FAIL\n")
		where := ""
		if len(res.BadKeys) > 0 {
			where = ", on key " + strings.Join(res.BadKeys, ", ")
		}
		fmt.Fprintf(w, "  The clients saw answers that no single copy of %s could have given%s:\n", what, where)
		fmt.Fprintf(w, "  no order of the operations, each placed between its request and its answer, explains\n")
		fmt.Fprintf(w, "  them all. %s\n", how)
		path := opts.viz
		if path == "" {
			path = filepath.Join(os.TempDir(), fmt.Sprintf("quorum-sim-%s-seed-%d.html", p.Name, cfg.Seed))
		}
		if err := res.Visualize(path); err != nil {
			fmt.Fprintf(w, "  (could not save the visualization: %v)\n", err)
		} else {
			fmt.Fprintf(w, "  Porcupine's view of the history is saved here; open it in a browser:\n    %s\n", path)
			fmt.Fprintf(w, "  It shows%s the longest ordering that works and the operation that cannot fit.\n", perKey)
		}
	}

	if failed {
		service, base := "", p.Config(cfg.Seed)
		if cfg.Controller && !base.Controller {
			service = " -controller"
		}
		if cfg.DataGroups != base.DataGroups {
			service = fmt.Sprintf(" -data-groups %d", cfg.DataGroups)
		}
		fmt.Fprintf(w, "\nRESULT: FAIL (seed %d). Replay: go run ./cmd/quorum-sim -profile %s%s -seed %d -check%s\n",
			cfg.Seed, p.Name, service, cfg.Seed, bugsFlag(cfg))
		if !opts.events {
			fmt.Fprintf(w, "Add -events to see everything that happened.\n")
		}
		return errFail
	}
	fmt.Fprintf(w, "\nRESULT: PASS\n")
	fmt.Fprintf(w, "(A pass means no bug showed up in this run. Checkers find bugs; they cannot prove there are none.)\n")
	return nil
}

func bugsFlag(cfg sim.Config) string {
	if cfg.Bugs == 0 {
		return ""
	}
	return " -bugs " + cfg.Bugs.String()
}

func printHeader(w io.Writer, cfg sim.Config, p sim.Profile, ticks int) {
	what, where := fmt.Sprintf("%d Raft nodes", cfg.Nodes), ""
	if cfg.DataGroups > 0 {
		what = fmt.Sprintf("a shard controller and %d data groups, of %d Raft nodes each,", cfg.DataGroups, cfg.Nodes)
		where = "in every cluster, "
	}
	fmt.Fprintf(w, "Simulating %s for %d ticks with seed %d (%s profile).\n", what, ticks, cfg.Seed, p.Name)
	fmt.Fprintf(w, "  Clock:    one tick is one step of the fake clock. Each node waits a random %d-%d ticks\n",
		cfg.ElectionTick, 2*cfg.ElectionTick-1)
	fmt.Fprintf(w, "            without hearing from a leader before it starts an election.\n")
	fmt.Fprintf(w, "            A leader sends a heartbeat every %d tick(s).\n", cfg.HeartbeatTick)
	fmt.Fprintf(w, "  Network:  %s of messages are lost; each takes %d-%d ticks to arrive, so some arrive out of order.\n",
		percent(cfg.DropRate), cfg.MinDelay, cfg.MaxDelay)
	var faults []string
	if cfg.LeaderCrashEvery > 0 {
		faults = append(faults, fmt.Sprintf("the leader crashes every %d ticks", cfg.LeaderCrashEvery))
	}
	if cfg.CrashRate > 0 {
		faults = append(faults, fmt.Sprintf("each tick there is a %s chance a random node crashes", percent(cfg.CrashRate)))
	}
	if cfg.PowerCutRate > 0 {
		faults = append(faults, fmt.Sprintf("a %s chance of a power cut during each save", percent(cfg.PowerCutRate)))
	}
	if cfg.PartitionRate > 0 {
		faults = append(faults, fmt.Sprintf("each tick a %s chance the network splits", percent(cfg.PartitionRate)))
	}
	if len(faults) == 0 {
		faults, where = append(faults, "none"), ""
	} else {
		faults = append(faults, fmt.Sprintf("crashed nodes restart after %d-%d ticks, at most %d down at once",
			cfg.MinDowntime, cfg.MaxDowntime, cfg.MaxDown))
	}
	fmt.Fprintf(w, "  Faults:   %s%s.\n", where, strings.Join(faults, "; "))
	switch {
	case cfg.Clients == 0:
		fmt.Fprintln(w, "  Clients:  none (add -ops 20 to see client requests replicated).")
	case cfg.MaxOps > 0:
		what := "put, get, append, delete"
		if cfg.Controller {
			what = "join, leave, query"
		}
		who := "whoever they think leads"
		if cfg.DataGroups > 0 {
			who = "the group they think owns the key"
		}
		fmt.Fprintf(w, "  Clients:  %d clients, %d operations in all (%s), each sent to %s.\n",
			cfg.Clients, cfg.MaxOps, what, who)
	default:
		fmt.Fprintf(w, "  Clients:  %d clients, each starting a new operation with a %s chance per tick.\n", cfg.Clients, percent(cfg.OpRate))
	}
	var raft []string
	if cfg.SnapshotEvery > 0 {
		raft = append(raft, fmt.Sprintf("each node snapshots its data every %d applied entries and keeps the last %d before it in memory",
			cfg.SnapshotEvery, cfg.KeepEntries))
	}
	reads := "reads use ReadIndex (no log entry)"
	if cfg.LogReads {
		reads = "reads go through the log"
	}
	raft = append(raft, reads, fmt.Sprintf("PreVote %s, CheckQuorum %s", onOff(!cfg.NoPreVote), onOff(!cfg.NoCheckQuorum)))
	fmt.Fprintf(w, "  Raft:     %s.\n", strings.Join(raft, "; "))
	if cfg.Controller {
		fmt.Fprintf(w, "  Service:  the shard controller, with %d shards. Clients add and remove %d different groups.\n", shard.Count, cfg.Groups)
	}
	if cfg.DataGroups > 0 {
		fmt.Fprintf(w, "  Shards:   %d, divided over the groups g1 to g%d. %d admins (a1, ...) add and remove groups, so shards\n",
			shard.Count, cfg.DataGroups, cfg.Admins)
		fmt.Fprintf(w, "            have to move, up to %d bytes at a time.\n", cfg.PieceSize)
	}
	if cfg.Bugs != 0 {
		fmt.Fprintf(w, "  BUG:      planted bug %s (%s).\n", cfg.Bugs, cfg.Bugs.Describe())
	}
	fmt.Fprintln(w)
}

func onOff(on bool) string {
	if on {
		return "on"
	}
	return "off"
}

func printSummary(w io.Writer, s sim.Simulation, cfg sim.Config) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Summary")
	for i, c := range s.Clusters() {
		var leaders []string
		for _, e := range c.Events() {
			if e.Kind == sim.EvLeader {
				leaders = append(leaders, fmt.Sprintf("term %d: n%d (tick %d)", e.Term, e.Node, e.Tick))
			}
		}
		if len(leaders) == 0 {
			leaders = append(leaders, "nobody was elected")
		}
		title := pick(i == 0, "Leaders:", "")
		if cfg.DataGroups > 0 {
			leaders[0] = pick(i == 0, "controller, ", fmt.Sprintf("g%d, ", i)) + leaders[0]
		}
		fmt.Fprintf(w, "  %-9s  %s\n", title, strings.Join(leaders, ", "))
	}
	st := s.Stats()
	fmt.Fprintf(w, "  Elections: %d started, %d crashes (%d power cuts), %d partitions\n",
		st.Elections, st.Crashes, st.PowerCuts, st.Partitions)
	if st.Snapshots+st.Installs > 0 {
		fmt.Fprintf(w, "  Snapshots: %d taken, %d installed from a leader\n", st.Snapshots, st.Installs)
	}
	fmt.Fprintf(w, "  Messages:  %d sent, %d lost by the network, %d cut by partitions, %d arrived at a crashed node\n",
		st.Sent, st.Dropped, st.Partitioned, st.LostToCrash)
	if st.Ops > 0 {
		fmt.Fprintf(w, "  Clients:   %d operations: %d answered, %d given up on (outcome unknown), %d requests resent\n",
			st.Ops, st.OpsDone, st.OpsUnknown, st.Retries)
	}
	if st.WrongGroup > 0 {
		fmt.Fprintf(w, "             %d requests reached a group that did not serve the key, and were refused\n", st.WrongGroup)
	}
	if sharded, ok := s.(*sim.Sharded); ok {
		printGroups(w, sharded)
	} else if st.Ops > 0 {
		one := s.Clusters()[0]
		if cfg.Controller {
			fmt.Fprintf(w, "  Shards:    %s\n", finalConfig(one, cfg))
		} else {
			fmt.Fprintf(w, "  Data:      %s\n", finalData(one, cfg))
		}
	}
	if v := s.Violations(); len(v) > 0 {
		fmt.Fprintf(w, "  Safety:    BROKEN, %d violation(s). First: %s\n", len(v), v[0])
	} else {
		fmt.Fprintln(w, "  Safety:    OK. One leader per term at most, all logs agree wherever they overlap,")
		fmt.Fprintln(w, "             every leader had every committed entry, and every node applied the same")
		fmt.Fprintln(w, "             commands in the same order.")
		if cfg.DataGroups > 0 {
			fmt.Fprintln(w, "             No shard was ever served by two groups, and nothing got lost when one moved.")
		}
	}
	flags := ""
	if cfg.Controller {
		flags = "-controller "
	}
	if cfg.DataGroups > 0 {
		flags = fmt.Sprintf("-data-groups %d ", cfg.DataGroups)
	}
	fmt.Fprintf(w, "\nThe same seed always tells the same story. Try another one: go run ./cmd/quorum-sim %s-seed %d\n", flags, cfg.Seed+1)
	fmt.Fprintf(w, "Or check a harsher run for linearizability: go run ./cmd/quorum-sim %s-seed %d -check\n", flags, cfg.Seed)
}

// printGroups says how far each group of a sharded Quorum has come in the
// end, and what it stores.
func printGroups(w io.Writer, s *sim.Sharded) {
	configs := s.Configs()
	if len(configs) == 1 {
		fmt.Fprintln(w, "  Shards:    no group ever joined, so nothing could be stored")
		return
	}
	st := s.Stats()
	fmt.Fprintf(w, "  Shards:    %d moved to another group, %d of them with data", st.Moves, st.DataMoves)
	if st.Retired > 0 {
		fmt.Fprintf(w, "; %d group(s) shut down for good after they had left", st.Retired)
	}
	fmt.Fprintf(w, "\n             the newest is %v\n", configs[len(configs)-1])
	data := s.Data()
	for i, id := range slices.Sorted(maps.Keys(data)) {
		num, finished := s.GroupConfig(id)
		at := "has no configuration"
		switch {
		case num > 0 && finished:
			at = fmt.Sprintf("has finished configuration %d", num)
		case num > 0:
			at = fmt.Sprintf("is still busy with configuration %d", num)
		}
		fmt.Fprintf(w, "  %-9s  g%d %s, and stores %s\n", pick(i == 0, "Data:", ""), id, at, listData(data[id]))
	}
}

func listData(data map[string]string) string {
	if len(data) == 0 {
		return "nothing"
	}
	var pairs []string
	for _, k := range slices.Sorted(maps.Keys(data)) {
		pairs = append(pairs, fmt.Sprintf("%s=%q", k, data[k]))
	}
	return strings.Join(pairs, " ")
}

// pick returns a if cond is true, else b.
func pick(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}

// finalData lists the keys in the store of the running node that has
// applied the most entries.
func finalData(s *sim.Sim, cfg sim.Config) string {
	id := mostApplied(s, cfg)
	if id == 0 {
		return "(every node is down)"
	}
	store := s.Store(id)
	var pairs []string
	for _, k := range store.Keys() {
		if res, _ := store.Apply(kv.Command{Op: kv.OpGet, Key: k}); res.Found {
			pairs = append(pairs, fmt.Sprintf("%s=%q", k, res.Value))
		}
	}
	if len(pairs) == 0 {
		return "(empty)"
	}
	return strings.Join(pairs, " ")
}

// finalConfig describes the newest shard configuration of the running node
// that has applied the most entries.
func finalConfig(s *sim.Sim, cfg sim.Config) string {
	id := mostApplied(s, cfg)
	if id == 0 {
		return "(every node is down)"
	}
	newest, err := s.Controller(id).Query(shard.Latest)
	if err != nil {
		return err.Error()
	}
	return newest.String()
}

// mostApplied returns the running node that has applied the most entries,
// or 0 if every node is down.
func mostApplied(s *sim.Sim, cfg sim.Config) uint64 {
	var id, best uint64
	for n := uint64(1); n <= uint64(cfg.Nodes); n++ {
		if st, up := s.Status(n); up && (id == 0 || st.Applied > best) {
			id, best = n, st.Applied
		}
	}
	return id
}

func percent(f float64) string {
	return strings.TrimSuffix(strings.TrimRight(fmt.Sprintf("%.2f", f*100), "0"), ".") + "%"
}
