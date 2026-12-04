package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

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
	errUsage     = errors.New("usage error")
	errViolation = errors.New("safety violation found")
)

// run simulates one cluster and prints its election story to stdout.
func run(args []string, stdout, stderr io.Writer) error {
	cfg := sim.Config{Seed: 42, DropRate: 0.05, LeaderCrashEvery: 100}
	fs := flag.NewFlagSet("quorum-sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg.RegisterFlags(fs)
	ticks := fs.Int("ticks", 300, "how many ticks to simulate")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errUsage
	}
	if fs.NArg() > 0 || *ticks < 1 {
		fmt.Fprintln(stderr, "usage: quorum-sim [-seed N] [-ticks N] [flags]; see -help")
		return errUsage
	}

	s, err := sim.New(cfg)
	if err != nil {
		return err
	}
	cfg = s.Config() // with defaults filled in

	printHeader(stdout, cfg, *ticks)
	s.Run(*ticks)
	fmt.Fprint(stdout, s.EventLog())
	printSummary(stdout, s, cfg)

	if len(s.Violations()) > 0 {
		return errViolation
	}
	return nil
}

func printHeader(w io.Writer, cfg sim.Config, ticks int) {
	fmt.Fprintf(w, "Simulating %d Raft nodes for %d ticks with seed %d.\n", cfg.Nodes, ticks, cfg.Seed)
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
	if len(faults) == 0 {
		faults = append(faults, "none")
	} else {
		faults = append(faults, fmt.Sprintf("crashed nodes restart after %d-%d ticks, at most %d down at once",
			cfg.MinDowntime, cfg.MaxDowntime, cfg.MaxDown))
	}
	fmt.Fprintf(w, "  Crashes:  %s.\n\n", strings.Join(faults, "; "))
}

func printSummary(w io.Writer, s *sim.Sim, cfg sim.Config) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Summary")
	var leaders []string
	for _, e := range s.Events() {
		if e.Kind == sim.EvLeader {
			leaders = append(leaders, fmt.Sprintf("term %d: n%d (tick %d)", e.Term, e.Node, e.Tick))
		}
	}
	if len(leaders) == 0 {
		leaders = append(leaders, "nobody was elected")
	}
	fmt.Fprintf(w, "  Leaders:   %s\n", strings.Join(leaders, ", "))
	st := s.Stats()
	fmt.Fprintf(w, "  Elections: %d started, %d crashes\n", st.Elections, st.Crashes)
	fmt.Fprintf(w, "  Messages:  %d sent, %d lost by the network, %d arrived at a crashed node\n",
		st.Sent, st.Dropped, st.LostToCrash)
	if v := s.Violations(); len(v) > 0 {
		fmt.Fprintf(w, "  Safety:    BROKEN, %d violation(s). First: %s\n", len(v), v[0])
	} else {
		fmt.Fprintln(w, "  Safety:    OK. Never two leaders in one term, never two votes from one node in one term.")
	}
	fmt.Fprintf(w, "\nThe same seed always tells the same story. Try another one: go run ./cmd/quorum-sim -seed %d\n", cfg.Seed+1)
}

func percent(f float64) string {
	return strings.TrimSuffix(strings.TrimRight(fmt.Sprintf("%.2f", f*100), "0"), ".") + "%"
}
