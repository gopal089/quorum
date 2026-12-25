package sim

import (
	"errors"
	"flag"
	"fmt"
	"strconv"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/shard"
)

// Config describes one simulated run. Every random choice in the run (timer
// lengths, message delays, drops, crashes, partitions, client requests) is
// drawn from a generator seeded with Seed, so the same Config always
// produces exactly the same run.
type Config struct {
	Seed  int64
	Nodes int // cluster size; default 5, or 3 with DataGroups

	ElectionTick  int // base election timeout in ticks; default 10
	HeartbeatTick int // ticks between leader heartbeats; default 1
	// MaxEntriesPerMsg caps the entries in one AppendEntries; 0 means the
	// raft default. Small values make replication happen in more, smaller
	// steps, which creates more interleavings to test.
	MaxEntriesPerMsg int

	DropRate float64 // chance that any one message is lost, 0 to 1
	MinDelay int     // fewest ticks a message takes to arrive; default 1
	MaxDelay int     // most ticks a message takes to arrive; default 3

	// CrashRate is the chance, each tick, that one random running node
	// crashes. A crash loses everything in memory; what was saved survives.
	CrashRate float64
	// LeaderCrashEvery crashes the current leader every that many ticks.
	// Zero turns it off.
	LeaderCrashEvery int
	// PowerCutRate is the chance that a power cut hits a node while it is
	// saving: the node loses what it was saving, then crashes. Anything it
	// had already sent stays sent, which is what makes a node that sends
	// before saving break Raft's promises.
	PowerCutRate float64
	// MinDowntime and MaxDowntime bound how long a crashed node stays down
	// before it restarts; defaults 20 and 60.
	MinDowntime int
	MaxDowntime int
	// MaxDown is the most nodes that may be down at once. Default: a
	// minority, (Nodes-1)/2, so a majority can always elect a leader. Set it
	// to Nodes to allow crashing everyone.
	MaxDown int

	// PartitionRate is the chance, each tick with no partition, that the
	// network splits: two groups that cannot reach each other, the leader
	// cut off from everyone, or some links failing in one direction only.
	// Clients can still reach every node.
	PartitionRate float64
	// MinPartition and MaxPartition bound how many ticks a partition lasts;
	// defaults 20 and 100.
	MinPartition int
	MaxPartition int

	// Clients is the number of simulated clients. Each runs one operation
	// at a time (PUT, GET, APPEND or DELETE), sent to the node it thinks is
	// the leader, retried with the same client ID and sequence number until
	// it gets an answer or gives up.
	Clients int
	// OpRate is the chance, each tick, that an idle client starts a new
	// operation.
	OpRate float64
	// MaxOps stops clients after that many operations in total. Zero means
	// no limit.
	MaxOps int
	// Keys is how many different keys the clients use; default 3. Few keys
	// mean many operations on the same key, which is where mistakes show.
	Keys int
	// RequestTimeout is how many ticks a client waits for an answer before
	// sending the request again; default 20.
	RequestTimeout int
	// GiveUpAfter is how many ticks a client keeps trying one operation
	// before giving up; its outcome is then unknown. Default 300.
	GiveUpAfter int
	// ClientCrashRate is the chance that a leader crashes right after taking
	// a client's request into its log, either before or after saving it.
	ClientCrashRate float64

	// CalmAt, if positive, is the tick at which the chaos stops: from then on
	// no message is lost, no node crashes, partitions heal, clients start no
	// new operations, and every crashed node restarts. Used to check that
	// the cluster then converges.
	CalmAt int

	// SnapshotEvery makes each node snapshot its key-value store and discard
	// the log entries it covers every that many applied entries. Zero means
	// never.
	SnapshotEvery uint64
	// KeepEntries is how many entries before a snapshot a node keeps in
	// memory (raft.Config.KeepEntries).
	KeepEntries uint64
	// LogReads sends GETs through the log instead of answering them with
	// ReadIndex.
	LogReads bool
	// NoPreVote and NoCheckQuorum turn off those Raft features, which are
	// on by default.
	NoPreVote     bool
	NoCheckQuorum bool

	// Controller makes the cluster replicate the shard controller (package
	// shard) instead of the key-value store. The clients then add and remove
	// groups and read configurations.
	Controller bool
	// Groups is how many different groups the clients of a shard controller
	// add and remove; default 8. With DataGroups it has to be the same number,
	// because a group that joins has to run, or no shard can move any more.
	Groups int
	// MaxJoin is the most groups that one of their JOINs adds; default 1.
	// Above 1, some JOINs also name a server that another group has, and
	// must be refused.
	MaxJoin int

	// DataGroups, if positive, makes the run a whole sharded Quorum (see
	// Sharded): a shard controller and this many data groups, each a cluster
	// of Nodes nodes with its own network, crashes and partitions. The
	// groups have the IDs from 1 up. The Clients work on keys, and have to
	// find the right group for each.
	DataGroups int
	// Admins is how many clients of a sharded Quorum's controller add and
	// remove groups; default 2. AdminRate is what OpRate is for the others;
	// default 0.02.
	Admins    int
	AdminRate float64
	// GroupTimeout is how many ticks a client of a sharded Quorum waits for
	// an answer from one group before it looks elsewhere; default 60.
	GroupTimeout int
	// PieceSize is how many bytes of a shard one group sends to another at a
	// time; default 60, so that a shard with a few keys takes several pieces.
	PieceSize int
	// MovesAtOnce is how many shards a group hands over to another one at the
	// same time; default 4. Real servers do it one after the other. More of
	// them at once is harder, so that is what gets tested.
	MovesAtOnce int

	// Bugs switches on planted bugs in every node, for tests that check the
	// suite catches them. Zero in normal runs.
	Bugs bugs.Set
}

// withDefaults fills in zero fields with their defaults.
func (c Config) withDefaults() Config {
	if c.DataGroups > 0 {
		c = c.withShardedDefaults()
	}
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
	if c.MinPartition == 0 {
		c.MinPartition = 20
	}
	if c.MaxPartition == 0 {
		c.MaxPartition = max(100, c.MinPartition)
	}
	if c.Keys == 0 {
		c.Keys = 3
	}
	if c.Groups == 0 {
		c.Groups = 8
	}
	if c.MaxJoin == 0 {
		c.MaxJoin = 1
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 20
	}
	if c.GiveUpAfter == 0 {
		c.GiveUpAfter = 300
	}
	return c
}

// withShardedDefaults fills in the zero fields that have another default, or
// only have one, in a run of a sharded Quorum.
func (c Config) withShardedDefaults() Config {
	if c.Nodes == 0 {
		c.Nodes = 3
	}
	if c.Groups == 0 {
		c.Groups = c.DataGroups
	}
	if c.Admins == 0 {
		c.Admins = 2
	}
	if c.AdminRate == 0 {
		c.AdminRate = 0.02
	}
	if c.GroupTimeout == 0 {
		c.GroupTimeout = max(60, c.RequestTimeout)
	}
	if c.PieceSize == 0 {
		c.PieceSize = 60
	}
	if c.MovesAtOnce == 0 {
		c.MovesAtOnce = 4
	}
	return c
}

func (c Config) validate() error {
	rate := func(name string, v float64) error {
		if v < 0 || v > 1 {
			return fmt.Errorf("sim: %s must be between 0 and 1, got %v", name, v)
		}
		return nil
	}
	for _, r := range []struct {
		name string
		v    float64
	}{{"DropRate", c.DropRate}, {"CrashRate", c.CrashRate}, {"PowerCutRate", c.PowerCutRate},
		{"PartitionRate", c.PartitionRate}, {"OpRate", c.OpRate}, {"ClientCrashRate", c.ClientCrashRate},
		{"AdminRate", c.AdminRate}} {
		if err := rate(r.name, r.v); err != nil {
			return err
		}
	}
	switch {
	case c.Nodes < 1 || c.Nodes > 99:
		return fmt.Errorf("sim: Nodes must be 1 to 99, got %d", c.Nodes)
	case c.MinDelay < 1 || c.MaxDelay < c.MinDelay:
		return fmt.Errorf("sim: need 1 <= MinDelay <= MaxDelay, got %d and %d", c.MinDelay, c.MaxDelay)
	case c.MinDowntime < 1 || c.MaxDowntime < c.MinDowntime:
		return fmt.Errorf("sim: need 1 <= MinDowntime <= MaxDowntime, got %d and %d", c.MinDowntime, c.MaxDowntime)
	case c.MinPartition < 1 || c.MaxPartition < c.MinPartition:
		return fmt.Errorf("sim: need 1 <= MinPartition <= MaxPartition, got %d and %d", c.MinPartition, c.MaxPartition)
	case c.LeaderCrashEvery < 0:
		return errors.New("sim: LeaderCrashEvery must not be negative")
	case c.MaxDown < 0 || c.MaxDown > c.Nodes:
		return fmt.Errorf("sim: MaxDown must be 0 to %d, got %d", c.Nodes, c.MaxDown)
	case c.CalmAt < 0 || c.MaxOps < 0 || c.MaxEntriesPerMsg < 0 || c.Clients < 0 || c.Clients > 1000:
		return errors.New("sim: CalmAt, MaxOps and MaxEntriesPerMsg must not be negative, Clients must be 0 to 1000")
	case c.Keys < 1 || c.Groups < 1 || c.MaxJoin < 1 || c.RequestTimeout < 1 || c.GiveUpAfter < c.RequestTimeout:
		return errors.New("sim: need Keys, Groups and MaxJoin >= 1 and 1 <= RequestTimeout <= GiveUpAfter")
	case c.DataGroups < 0 || c.DataGroups > shard.Count:
		return fmt.Errorf("sim: DataGroups must be 0 to %d, got %d", shard.Count, c.DataGroups)
	case c.DataGroups > 0 && c.Groups != c.DataGroups:
		return fmt.Errorf("sim: with DataGroups, Groups must be the same number, got %d and %d", c.DataGroups, c.Groups)
	case c.DataGroups > 0 && c.Controller:
		return errors.New("sim: Controller is for a shard controller alone; DataGroups brings its own")
	case c.DataGroups > 0 && (c.Admins < 1 || c.Admins > 1000 || c.GroupTimeout < c.RequestTimeout):
		return errors.New("sim: need Admins 1 to 1000 and GroupTimeout >= RequestTimeout")
	case c.DataGroups > 0 && (c.PieceSize < 1 || c.MovesAtOnce < 1 || c.MovesAtOnce > shard.Count):
		return fmt.Errorf("sim: need PieceSize >= 1 and MovesAtOnce 1 to %d", shard.Count)
	}
	return nil
}

// bugsFlag lets a bugs.Set be a command-line flag.
type bugsFlag struct{ s *bugs.Set }

func (f bugsFlag) String() string {
	if f.s == nil {
		return "none"
	}
	return f.s.String()
}

func (f bugsFlag) Set(v string) error {
	b, err := bugs.Parse(v)
	if err != nil {
		return err
	}
	*f.s = b
	return nil
}

// RegisterFlags defines a command-line flag for every field, writing into c.
// Fields already set in c become the flag defaults.
func (c *Config) RegisterFlags(fs *flag.FlagSet) {
	fs.Int64Var(&c.Seed, "seed", c.Seed, "random seed: the same seed replays the same run")
	fs.IntVar(&c.Nodes, "nodes", c.Nodes, "number of nodes")
	fs.IntVar(&c.ElectionTick, "election-tick", c.ElectionTick, "base election timeout in ticks (actual: random in [n, 2n))")
	fs.IntVar(&c.HeartbeatTick, "heartbeat-tick", c.HeartbeatTick, "ticks between leader heartbeats")
	fs.IntVar(&c.MaxEntriesPerMsg, "max-entries-per-msg", c.MaxEntriesPerMsg, "most entries in one AppendEntries (0 = raft default)")
	fs.Float64Var(&c.DropRate, "drop", c.DropRate, "chance that a message is lost (0 to 1)")
	fs.IntVar(&c.MinDelay, "min-delay", c.MinDelay, "fewest ticks a message takes to arrive")
	fs.IntVar(&c.MaxDelay, "max-delay", c.MaxDelay, "most ticks a message takes to arrive")
	fs.Float64Var(&c.CrashRate, "crash-rate", c.CrashRate, "chance per tick that a random node crashes")
	fs.IntVar(&c.LeaderCrashEvery, "crash-leader-every", c.LeaderCrashEvery, "crash the leader every N ticks (0 = never)")
	fs.Float64Var(&c.PowerCutRate, "power-cuts", c.PowerCutRate, "chance that a power cut hits a node while it saves")
	fs.IntVar(&c.MinDowntime, "min-downtime", c.MinDowntime, "fewest ticks a crashed node stays down")
	fs.IntVar(&c.MaxDowntime, "max-downtime", c.MaxDowntime, "most ticks a crashed node stays down")
	fs.IntVar(&c.MaxDown, "max-down", c.MaxDown, "most nodes down at once (0 = a minority)")
	fs.Float64Var(&c.PartitionRate, "partitions", c.PartitionRate, "chance per tick that the network splits")
	fs.IntVar(&c.MinPartition, "min-partition", c.MinPartition, "fewest ticks a partition lasts")
	fs.IntVar(&c.MaxPartition, "max-partition", c.MaxPartition, "most ticks a partition lasts")
	fs.IntVar(&c.Clients, "clients", c.Clients, "number of simulated clients")
	fs.Float64Var(&c.OpRate, "op-rate", c.OpRate, "chance per tick that an idle client starts an operation")
	fs.IntVar(&c.MaxOps, "max-ops", c.MaxOps, "stop clients after this many operations (0 = no limit)")
	fs.IntVar(&c.Keys, "keys", c.Keys, "number of different keys clients use")
	fs.IntVar(&c.RequestTimeout, "request-timeout", c.RequestTimeout, "ticks a client waits before resending a request")
	fs.IntVar(&c.GiveUpAfter, "give-up-after", c.GiveUpAfter, "ticks a client keeps trying one operation")
	fs.Float64Var(&c.ClientCrashRate, "client-crash-rate", c.ClientCrashRate, "chance a leader crashes right after taking a client's write")
	fs.IntVar(&c.CalmAt, "calm-at", c.CalmAt, "tick at which the chaos stops and crashed nodes restart (0 = never)")
	fs.Uint64Var(&c.SnapshotEvery, "snapshot-every", c.SnapshotEvery, "each node snapshots its state every N applied entries (0 = never)")
	fs.Uint64Var(&c.KeepEntries, "keep-entries", c.KeepEntries, "entries before a snapshot each node keeps in memory")
	fs.BoolVar(&c.LogReads, "log-reads", c.LogReads, "send reads through the log instead of using ReadIndex")
	fs.BoolVar(&c.NoPreVote, "no-prevote", c.NoPreVote, "turn off PreVote")
	fs.BoolVar(&c.NoCheckQuorum, "no-check-quorum", c.NoCheckQuorum, "turn off CheckQuorum")
	fs.BoolVar(&c.Controller, "controller", c.Controller, "replicate the shard controller instead of the key-value store")
	fs.IntVar(&c.Groups, "groups", c.Groups, "number of different groups the shard controller's clients add and remove")
	fs.IntVar(&c.MaxJoin, "max-join", c.MaxJoin, "most groups the shard controller's clients add in one JOIN")
	fs.IntVar(&c.DataGroups, "data-groups", c.DataGroups, "simulate a sharded Quorum: a shard controller and this many data groups (0 = one cluster)")
	fs.IntVar(&c.Admins, "admins", c.Admins, "with -data-groups: clients that add and remove groups")
	fs.Float64Var(&c.AdminRate, "admin-rate", c.AdminRate, "with -data-groups: chance per tick that an idle one of them starts an operation")
	fs.IntVar(&c.GroupTimeout, "group-timeout", c.GroupTimeout, "with -data-groups: ticks a client asks one group before it looks elsewhere")
	fs.IntVar(&c.PieceSize, "piece-size", c.PieceSize, "with -data-groups: bytes of a shard that one group sends to another at a time")
	fs.IntVar(&c.MovesAtOnce, "moves-at-once", c.MovesAtOnce, "with -data-groups: shards that a group hands over to another one at the same time")
	fs.Var(bugsFlag{&c.Bugs}, "bugs", "planted bugs to switch on, comma-separated (for testing the tests)")
}

// Args returns command-line flags that reproduce c, for printing a "run
// this to replay it" command.
func (c Config) Args() []string {
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	i := strconv.Itoa
	args := []string{
		"-seed", strconv.FormatInt(c.Seed, 10),
		"-nodes", i(c.Nodes),
		"-election-tick", i(c.ElectionTick),
		"-heartbeat-tick", i(c.HeartbeatTick),
		"-max-entries-per-msg", i(c.MaxEntriesPerMsg),
		"-drop", f(c.DropRate),
		"-min-delay", i(c.MinDelay),
		"-max-delay", i(c.MaxDelay),
		"-crash-rate", f(c.CrashRate),
		"-crash-leader-every", i(c.LeaderCrashEvery),
		"-power-cuts", f(c.PowerCutRate),
		"-min-downtime", i(c.MinDowntime),
		"-max-downtime", i(c.MaxDowntime),
		"-max-down", i(c.MaxDown),
		"-partitions", f(c.PartitionRate),
		"-min-partition", i(c.MinPartition),
		"-max-partition", i(c.MaxPartition),
		"-clients", i(c.Clients),
		"-op-rate", f(c.OpRate),
		"-max-ops", i(c.MaxOps),
		"-keys", i(c.Keys),
		"-request-timeout", i(c.RequestTimeout),
		"-give-up-after", i(c.GiveUpAfter),
		"-client-crash-rate", f(c.ClientCrashRate),
		"-calm-at", i(c.CalmAt),
		"-snapshot-every", strconv.FormatUint(c.SnapshotEvery, 10),
		"-keep-entries", strconv.FormatUint(c.KeepEntries, 10),
		"-groups", i(c.Groups),
		"-max-join", i(c.MaxJoin),
		"-data-groups", i(c.DataGroups),
		"-admins", i(c.Admins),
		"-admin-rate", f(c.AdminRate),
		"-group-timeout", i(c.GroupTimeout),
		"-piece-size", i(c.PieceSize),
		"-moves-at-once", i(c.MovesAtOnce),
	}
	for _, b := range []struct {
		on   bool
		flag string
	}{{c.LogReads, "-log-reads"}, {c.NoPreVote, "-no-prevote"}, {c.NoCheckQuorum, "-no-check-quorum"}, {c.Controller, "-controller"}} {
		if b.on {
			args = append(args, b.flag)
		}
	}
	if c.Bugs != 0 {
		args = append(args, "-bugs", c.Bugs.String())
	}
	return args
}
