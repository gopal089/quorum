package sim

// Named configurations used by the tests, CI and quorum-sim. Each is a
// function of the seed, so a seed number alone names a run.

// ChaosConfig is harsh, all-round chaos: a fifth of all messages lost, long
// and uneven delays (so messages arrive out of order), random crashes of any
// node (even a majority), the leader crashed every 40 ticks, power cuts,
// partitions, clients writing and reading, and at most 2 entries per
// AppendEntries so replication happens in many small, interleaved steps.
func ChaosConfig(seed int64) Config {
	return Config{
		Seed:             seed,
		NoPreVote:        classic(seed),
		NoCheckQuorum:    classic(seed),
		DropRate:         0.2,
		MinDelay:         1,
		MaxDelay:         6,
		CrashRate:        0.03,
		LeaderCrashEvery: 40,
		PowerCutRate:     0.01,
		MinDowntime:      5,
		MaxDowntime:      40,
		MaxDown:          5,
		PartitionRate:    0.02,
		Clients:          4,
		OpRate:           0.5,
		ClientCrashRate:  0.02,
		MaxEntriesPerMsg: 2,
		SnapshotEvery:    4,
		KeepEntries:      2,
	}
}

// LeaderChurnConfig hunts for the Figure 8 problem: the leader crashes every
// 15 ticks and comes back quickly, every AppendEntries carries one entry,
// and no message is lost, so leaders often get older entries onto a
// majority before their own term's no-op. Eight busy clients that resend
// after 10 ticks keep uncommitted entries in the logs when leaders crash;
// with four clients the Figure 8 bug was caught about 5 times less often.
func LeaderChurnConfig(seed int64) Config {
	c := ChaosConfig(seed)
	c.DropRate = 0
	c.LeaderCrashEvery = 15
	c.MinDowntime, c.MaxDowntime = 3, 20
	c.MaxEntriesPerMsg = 1
	c.PartitionRate = 0
	c.Clients, c.OpRate, c.RequestTimeout = 8, 1, 10
	return c
}

// CheckConfig is the configuration for linearizability checking: five
// clients working on three keys while the network keeps splitting
// (including cutting the leader off from everyone), nodes crash, and power
// cuts hit. At most a minority is down at once, so the cluster keeps making
// progress and the clients' history has plenty to check.
func CheckConfig(seed int64) Config {
	return Config{
		Seed:             seed,
		NoPreVote:        classic(seed),
		NoCheckQuorum:    classic(seed),
		DropRate:         0.05,
		MinDelay:         1,
		MaxDelay:         4,
		CrashRate:        0.01,
		PowerCutRate:     0.005,
		MinDowntime:      10,
		MaxDowntime:      50,
		PartitionRate:    0.03,
		MinPartition:     20,
		MaxPartition:     80,
		Clients:          5,
		OpRate:           0.5,
		Keys:             3,
		ClientCrashRate:  0.01,
		RequestTimeout:   15,
		GiveUpAfter:      200,
		MaxEntriesPerMsg: 4,
		SnapshotEvery:    16,
		KeepEntries:      8,
	}
}

// ControllerConfig is CheckConfig for the shard controller: five clients
// adding, removing and reading groups while the network keeps splitting,
// nodes crash and power cuts hit. One JOIN adds up to three groups.
func ControllerConfig(seed int64) Config {
	c := CheckConfig(seed)
	c.Controller = true
	c.MaxJoin = 3
	return c
}

// ShardedConfig is CheckConfig for a whole sharded Quorum: a shard
// controller and three data groups, of three nodes each. Every one of the
// four clusters has crashes, power cuts and partitions of its own. Five
// clients work on six keys, which are in different shards, while two admins
// add and remove groups, one of which is not running.
func ShardedConfig(seed int64) Config {
	c := CheckConfig(seed)
	c.Nodes, c.DataGroups, c.Groups = 3, 3, 4
	c.MaxJoin = 2
	c.Keys = 6
	c.SnapshotEvery, c.KeepEntries = 6, 2 // each log is shorter than the one of a single cluster
	return c
}

// classic reports whether a profile runs seed with PreVote and CheckQuorum
// switched off. Half the seeds run each way, so both are tested: with
// them, the setup the server uses; without them, more elections, more
// conflicting logs to repair and longer-lived cut-off leaders, the
// situations that hidden bugs need.
func classic(seed int64) bool { return seed%2 == 1 }

// CheckTicks is how long a CheckConfig run lasts.
const CheckTicks = 600

// StoryConfig is a gentle run for reading: little message loss, the leader
// crashed every 100 ticks, and two clients doing ten operations.
func StoryConfig(seed int64) Config {
	return Config{Seed: seed, DropRate: 0.05, LeaderCrashEvery: 100, Clients: 2, OpRate: 0.06, MaxOps: 10,
		SnapshotEvery: 5, KeepEntries: 1}
}

// Profile is a named configuration with a run length.
type Profile struct {
	Name   string
	About  string
	Config func(seed int64) Config
	Ticks  int
}

// Profiles lists the named configurations, as used by the tests, CI and
// quorum-sim's -profile flag.
var Profiles = []Profile{
	{"story", "a gentle run to read: 2 clients, the leader crashed every 100 ticks", StoryConfig, 300},
	{"chaos", "harsh all-round chaos: message loss, crashes, power cuts, partitions", ChaosConfig, 500},
	{"leader-churn", "the leader crashed every 15 ticks, one entry per message, 8 busy clients (hunts Figure 8 bugs)", LeaderChurnConfig, 500},
	{"check", "5 clients on 3 keys under partitions, crashes and power cuts", CheckConfig, CheckTicks},
	{"controller", "the check profile for the shard controller: 5 clients adding, removing and reading groups", ControllerConfig, CheckTicks},
	{"sharded", "the check profile for a sharded Quorum: a shard controller and 3 data groups, each under partitions, crashes and power cuts", ShardedConfig, CheckTicks},
}

// ProfileByName returns the profile with the given name.
func ProfileByName(name string) (Profile, bool) {
	for _, p := range Profiles {
		if p.Name == name {
			return p, true
		}
	}
	return Profile{}, false
}
