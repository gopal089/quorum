package sim

import (
	"errors"
	"flag"
	"fmt"
	"strconv"
)

// Config describes one simulated run. Every random choice in the run (timer
// lengths, message delays, drops, crashes) is drawn from a generator seeded
// with Seed, so the same Config always produces exactly the same run.
type Config struct {
	Seed  int64
	Nodes int // cluster size; default 5

	ElectionTick  int // base election timeout in ticks; default 10
	HeartbeatTick int // ticks between leader heartbeats; default 1

	DropRate float64 // chance that any one message is lost, 0 to 1
	MinDelay int     // fewest ticks a message takes to arrive; default 1
	MaxDelay int     // most ticks a message takes to arrive; default 3

	// CrashRate is the chance, each tick, that one random running node
	// crashes.
	CrashRate float64
	// LeaderCrashEvery crashes the current leader every that many ticks.
	// Zero turns it off.
	LeaderCrashEvery int
	// MinDowntime and MaxDowntime bound how long a crashed node stays down
	// before it restarts; defaults 20 and 60.
	MinDowntime int
	MaxDowntime int
	// MaxDown is the most nodes that may be down at once. Default: a
	// minority, (Nodes-1)/2, so a majority can always elect a leader. Set it
	// to Nodes to allow crashing everyone.
	MaxDown int

	// CalmAt, if positive, is the tick at which the chaos stops: from then on
	// no message is lost, no node crashes, clients stop writing, and every
	// crashed node restarts. Used to check that the cluster then converges.
	CalmAt int

	// WriteRate is the chance, each tick, that a client sends a new write to
	// the current leader. A write that finds no leader waits and retries.
	WriteRate float64
	// MaxWrites stops clients after that many writes. Zero means no limit.
	MaxWrites int
	// MaxEntriesPerMsg caps the entries in one AppendEntries; 0 means the
	// raft default. Small values make replication happen in more, smaller
	// steps, which creates more interleavings to test.
	MaxEntriesPerMsg int
}

// withDefaults fills in zero fields with their defaults.
func (c Config) withDefaults() Config {
	if c.Nodes == 0 {
		c.Nodes = 5
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.MinDelay == 0 {
		c.MinDelay = 1
	}
	if c.MaxDelay == 0 {
		c.MaxDelay = max(3, c.MinDelay)
	}
	if c.MinDowntime == 0 {
		c.MinDowntime = 20
	}
	if c.MaxDowntime == 0 {
		c.MaxDowntime = max(60, c.MinDowntime)
	}
	if c.MaxDown == 0 {
		c.MaxDown = (c.Nodes - 1) / 2
	}
	return c
}

func (c Config) validate() error {
	switch {
	case c.Nodes < 1 || c.Nodes > 99:
		return fmt.Errorf("sim: Nodes must be 1 to 99, got %d", c.Nodes)
	case c.DropRate < 0 || c.DropRate > 1:
		return fmt.Errorf("sim: DropRate must be between 0 and 1, got %v", c.DropRate)
	case c.CrashRate < 0 || c.CrashRate > 1:
		return fmt.Errorf("sim: CrashRate must be between 0 and 1, got %v", c.CrashRate)
	case c.MinDelay < 1 || c.MaxDelay < c.MinDelay:
		return fmt.Errorf("sim: need 1 <= MinDelay <= MaxDelay, got %d and %d", c.MinDelay, c.MaxDelay)
	case c.MinDowntime < 1 || c.MaxDowntime < c.MinDowntime:
		return fmt.Errorf("sim: need 1 <= MinDowntime <= MaxDowntime, got %d and %d", c.MinDowntime, c.MaxDowntime)
	case c.LeaderCrashEvery < 0:
		return errors.New("sim: LeaderCrashEvery must not be negative")
	case c.MaxDown < 0 || c.MaxDown > c.Nodes:
		return fmt.Errorf("sim: MaxDown must be 0 to %d, got %d", c.Nodes, c.MaxDown)
	case c.WriteRate < 0 || c.WriteRate > 1:
		return fmt.Errorf("sim: WriteRate must be between 0 and 1, got %v", c.WriteRate)
	case c.CalmAt < 0 || c.MaxWrites < 0 || c.MaxEntriesPerMsg < 0:
		return errors.New("sim: CalmAt, MaxWrites and MaxEntriesPerMsg must not be negative")
	}
	return nil
}

// RegisterFlags defines a command-line flag for every field, writing into c.
// Fields already set in c become the flag defaults.
func (c *Config) RegisterFlags(fs *flag.FlagSet) {
	fs.Int64Var(&c.Seed, "seed", c.Seed, "random seed: the same seed replays the same run")
	fs.IntVar(&c.Nodes, "nodes", c.Nodes, "number of nodes")
	fs.IntVar(&c.ElectionTick, "election-tick", c.ElectionTick, "base election timeout in ticks (actual: random in [n, 2n))")
	fs.IntVar(&c.HeartbeatTick, "heartbeat-tick", c.HeartbeatTick, "ticks between leader heartbeats")
	fs.Float64Var(&c.DropRate, "drop", c.DropRate, "chance that a message is lost (0 to 1)")
	fs.IntVar(&c.MinDelay, "min-delay", c.MinDelay, "fewest ticks a message takes to arrive")
	fs.IntVar(&c.MaxDelay, "max-delay", c.MaxDelay, "most ticks a message takes to arrive")
	fs.Float64Var(&c.CrashRate, "crash-rate", c.CrashRate, "chance per tick that a random node crashes")
	fs.IntVar(&c.LeaderCrashEvery, "crash-leader-every", c.LeaderCrashEvery, "crash the leader every N ticks (0 = never)")
	fs.IntVar(&c.MinDowntime, "min-downtime", c.MinDowntime, "fewest ticks a crashed node stays down")
	fs.IntVar(&c.MaxDowntime, "max-downtime", c.MaxDowntime, "most ticks a crashed node stays down")
	fs.IntVar(&c.MaxDown, "max-down", c.MaxDown, "most nodes down at once (0 = a minority)")
	fs.IntVar(&c.CalmAt, "calm-at", c.CalmAt, "tick at which drops, crashes and writes stop and crashed nodes restart (0 = never)")
	fs.Float64Var(&c.WriteRate, "write-rate", c.WriteRate, "chance per tick that a client sends a write to the leader")
	fs.IntVar(&c.MaxWrites, "max-writes", c.MaxWrites, "stop clients after this many writes (0 = no limit)")
	fs.IntVar(&c.MaxEntriesPerMsg, "max-entries-per-msg", c.MaxEntriesPerMsg, "most entries in one AppendEntries (0 = raft default)")
}

// Args returns command-line flags that reproduce c, for printing a
// "run this to replay it" command.
func (c Config) Args() []string {
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	return []string{
		"-seed", strconv.FormatInt(c.Seed, 10),
		"-nodes", strconv.Itoa(c.Nodes),
		"-election-tick", strconv.Itoa(c.ElectionTick),
		"-heartbeat-tick", strconv.Itoa(c.HeartbeatTick),
		"-drop", f(c.DropRate),
		"-min-delay", strconv.Itoa(c.MinDelay),
		"-max-delay", strconv.Itoa(c.MaxDelay),
		"-crash-rate", f(c.CrashRate),
		"-crash-leader-every", strconv.Itoa(c.LeaderCrashEvery),
		"-min-downtime", strconv.Itoa(c.MinDowntime),
		"-max-downtime", strconv.Itoa(c.MaxDowntime),
		"-max-down", strconv.Itoa(c.MaxDown),
		"-calm-at", strconv.Itoa(c.CalmAt),
		"-write-rate", f(c.WriteRate),
		"-max-writes", strconv.Itoa(c.MaxWrites),
		"-max-entries-per-msg", strconv.Itoa(c.MaxEntriesPerMsg),
	}
}
