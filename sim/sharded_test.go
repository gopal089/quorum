package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

func mustNewSharded(t testing.TB, cfg Config) *Sharded {
	t.Helper()
	s, err := NewSharded(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestShardedStory checks that the story of a run tells how groups join, how
// they get their configuration, and how clients find the right group.
func TestShardedStory(t *testing.T) {
	s := mustNewSharded(t, Config{Seed: 8, DataGroups: 2, Clients: 3, OpRate: 0.3, LeaderCrashEvery: 150, SnapshotEvery: 10})
	s.Run(800)
	log := s.EventLog()
	for _, want := range []string{
		"controller  client a1 sends join(g1, g2) (request #1)",
		"controller  client a2 sends ",
		"makes configuration 1 (shards per group: g1 32, g2 32): g1 and g2 join and take over 64 shards",
		"controller  client g1-n", " sends query(1) (request #1)",
		"→ refused, no such configuration: asked for 1, the newest is 0",
		"adds configuration 1 to its log as entry ",
		"COMMITS entry 2: configuration 1.",
		"goes by configuration 1 (shards per group: g1 32, g2 32) from now on: g1 serves 32 shards",
		"goes by configuration 1 (shards per group: g1 32, g2 32) from now on: g2 serves 32 shards",
		"clients     client c1 needs shard ", ", and reads the configuration in use to find its group",
		", and reads the newest configuration to find its group",
		"clients     client c2 asks g1, the owner of shard ", "g1          client c2 sends ",
		"refused, wrong group: shard ", "but no such group is running",
		"g2          n2 crashes", "SNAPSHOT of its configurations", "SNAPSHOT of its key-value store",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("event log has no %q", want)
		}
	}
	if t.Failed() {
		t.Log(log)
	}
	if v := s.Violations(); len(v) > 0 {
		t.Fatal(v[0])
	}
	for _, e := range s.Events() {
		if e.Cluster == "" {
			t.Fatalf("an event does not say which cluster it is about: %v", e)
		}
	}
}

// TestShardedConverges stops the chaos after 300 ticks. Then every client
// must get its answer, every group must go by the configuration in use, even
// when there are newer ones, and every key must be where it belongs.
func TestShardedConverges(t *testing.T) {
	t.Parallel()
	const seeds, bound = 150, 600
	newer, keys, slowest := 0, 0, 0
	for seed := int64(1); seed <= seeds; seed++ {
		cfg := ShardedConfig(seed)
		cfg.CalmAt = 300
		s := mustNewSharded(t, cfg)
		s.Run(cfg.CalmAt)
		if _, ok := s.official(); !ok {
			t.Fatalf("seed %d: no group joined in %d ticks", seed, cfg.CalmAt)
		}
		unknown := s.Stats().OpsUnknown
		if !s.RunUntil(func() bool { return s.ClientsBusy() == 0 && s.Converged() }, bound) {
			t.Fatalf("seed %d: not converged %d ticks after the chaos stopped\nreplay: %s\n%s",
				seed, bound, replayHint(s.Config(), s.Now()), tail(s.EventLog(), 30))
		}
		slowest = max(slowest, s.Now()-cfg.CalmAt)
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
		if got := s.Stats().OpsUnknown; got > unknown+cfg.Clients {
			t.Fatalf("seed %d: %d operations were given up on after the chaos stopped", seed, got-unknown)
		}
		inUse, _ := s.official()
		if len(s.Configs()) > 2 {
			newer++
		}
		for _, g := range s.groups {
			for _, sn := range g.sim.nodes {
				if state := sn.rep.(groupReplica).state; state.ID() != g.id || !state.Config().Equal(inUse) {
					t.Fatalf("seed %d: n%d of g%d is in group %d and goes by %v, want %v", seed, sn.id, g.id, state.ID(), state.Config(), inUse)
				}
			}
		}
		for id, data := range s.Data() {
			for key := range data {
				if owner := inUse.Shards[shard.Of(key)]; owner != id {
					t.Fatalf("seed %d: g%d stores %s, which belongs to g%d", seed, id, key, owner)
				}
				keys++
			}
		}
	}
	if newer < seeds/2 || keys < seeds*2 {
		t.Fatalf("only %d runs had a newer configuration, and only %d keys were stored; the test shows little", newer, keys)
	}
	t.Logf("%d runs converged within %d ticks (bound %d); in %d of them, there was a configuration newer than the one in use", seeds, slowest, bound, newer)
}

// TestShardedPowerCuts lets every node of every cluster save a snapshot after
// each entry, under many power cuts. So some hit the shard controller's
// leader right after it has made a configuration and handed it out, before
// any other node has made it (seed 135 is such a run).
func TestShardedPowerCuts(t *testing.T) {
	t.Parallel()
	cuts := 0
	for seed := int64(101); seed <= 180; seed++ {
		cfg := ShardedConfig(seed)
		cfg.SnapshotEvery, cfg.KeepEntries, cfg.PowerCutRate = 1, 0, 0.05
		s := mustNewSharded(t, cfg)
		s.Run(CheckTicks)
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, v[0], replayHint(s.Config(), s.Now()))
		}
		if r := s.CheckLinearizable(time.Minute); !r.Linearizable {
			t.Fatalf("seed %d: not linearizable (keys %v)\nreplay: %s", seed, r.BadKeys, replayHint(s.Config(), s.Now()))
		}
		cuts += s.Stats().SnapshotPowerCuts
	}
	if cuts < 80 {
		t.Fatalf("only %d power cuts hit a snapshot being saved; the test shows little", cuts)
	}
}

// TestUnownedShardsLoseData looks at what clients notice of planted bug (h),
// a group that serves shards it does not own. The referee sees the mistake
// itself, but the harm is real too: the group answers from a store of its
// own, so data seems lost, and the clients' history alone gives it away.
func TestUnownedShardsLoseData(t *testing.T) {
	t.Parallel()
	const seeds = 40
	noticed := 0
	for seed := int64(1); seed <= seeds; seed++ {
		cfg := ShardedConfig(seed)
		cfg.Bugs = bugs.ServeUnowned
		s := mustNewSharded(t, cfg)
		s.Run(CheckTicks)
		if r := s.CheckLinearizable(time.Minute); !r.Linearizable {
			noticed++
			if len(r.BadKeys) == 0 {
				t.Errorf("seed %d: the failure is not about any key", seed)
			}
		}
		for _, v := range s.Violations() {
			if v.Property != ShardOwnership {
				t.Errorf("seed %d: the planted bug broke something else: %v", seed, v)
			}
		}
	}
	if noticed < seeds/2 {
		t.Fatalf("the clients' history gave the planted bug away in only %d of %d runs", noticed, seeds)
	}
	t.Logf("the clients' history gave the planted bug away in %d of %d runs", noticed, seeds)
}

// TestRefereeJudgesDataGroups gives nodes of a data group states they must
// not have and expects the referee to notice.
func TestRefereeJudgesDataGroups(t *testing.T) {
	// With the planted bug, a node takes such a state from a snapshot. (Without
	// clients, it does nothing else.)
	quiet := Config{Seed: 1, DataGroups: 2, AdminRate: 1, Bugs: bugs.ServeUnowned}
	ready := func() *Sharded {
		t.Helper()
		s := mustNewSharded(t, quiet)
		if !s.RunUntil(func() bool { return len(s.Configs()) > 2 && s.Converged() }, 1000) {
			t.Fatal("setup: the groups did not get their configuration")
		}
		return s
	}
	// give replaces the state of node 1 of group 1.
	give := func(s *Sharded, cmds ...group.Command) string {
		t.Helper()
		other := group.NewStateWithBugs(bugs.ServeUnowned)
		for _, cmd := range cmds {
			if _, err := other.Apply(cmd); err != nil {
				t.Fatal(err)
			}
		}
		g := s.groups[0]
		if err := g.sim.nodes[0].rep.(groupReplica).state.Restore(other.Snapshot()); err != nil {
			t.Fatal(err)
		}
		g.service.applied(g.sim, g.sim.nodes[0], true)
		var out []string
		for _, v := range s.Violations() {
			out = append(out, v.Property+": "+v.Detail)
		}
		return strings.Join(out, "\n")
	}
	s := ready()
	inUse, _ := s.official()
	adopt := func(id shard.GroupID, cfg shard.Config) group.Command {
		return group.Command{Adopt: &group.Adoption{Group: id, Config: cfg}}
	}
	put := func(owner shard.GroupID) group.Command {
		for _, key := range []string{"k0", "k1", "k2", "k3", "k4", "k5"} {
			if inUse.Shards[shard.Of(key)] == owner {
				return group.Command{KV: kv.Command{Op: kv.OpPut, Key: key, Value: []byte("v")}}
			}
		}
		t.Fatalf("setup: group %d owns none of the keys in %v", owner, inUse)
		return group.Command{}
	}

	if got := give(s, adopt(1, inUse), put(1)); got != "" {
		t.Fatalf("a correct state broke %q", got)
	}
	if got := give(s, adopt(1, inUse), put(2)); !strings.HasPrefix(got, ShardOwnership) || !strings.Contains(got, "belongs to g2 in configuration 1") {
		t.Errorf("a key of another group broke %q, want %s", got, ShardOwnership)
	}
	if got := give(ready(), adopt(2, inUse)); !strings.HasPrefix(got, ShardOwnership) || !strings.Contains(got, "as group 2") {
		t.Errorf("a node that takes itself for another group broke %q, want %s", got, ShardOwnership)
	}
	swapped := inUse.Clone()
	for i, id := range swapped.Shards {
		swapped.Shards[i] = 3 - id
	}
	if got := give(ready(), adopt(1, swapped)); !strings.HasPrefix(got, ShardOwnership) || !strings.Contains(got, "but the shard controller made") {
		t.Errorf("another configuration 1 broke %q, want %s", got, ShardOwnership)
	}

	early := mustNewSharded(t, quiet) // no configuration has been made yet
	if got := give(early, adopt(1, inUse), put(1)); strings.Count(got, ShardOwnership) != 2 ||
		!strings.Contains(got, "which the shard controller has not made") || !strings.Contains(got, "there is no configuration yet") {
		t.Errorf("a configuration out of nowhere and a key stored by it broke %q, want %s twice", got, ShardOwnership)
	}
}

// TestShardedParts checks what a sharded run says about its parts.
func TestShardedParts(t *testing.T) {
	s := mustNewSharded(t, ShardedConfig(2))
	s.Run(CheckTicks)
	clusters := s.Clusters()
	if len(clusters) != 4 || clusters[0].Controller(1) == nil && clusters[0].Controller(2) == nil && clusters[0].Controller(3) == nil {
		t.Fatalf("%d clusters, want a shard controller and 3 data groups", len(clusters))
	}
	var sum Stats
	events := 0
	for i, c := range clusters {
		sum.addCluster(c.Stats())
		events += len(c.Events())
		if i > 0 && (c.History() != nil || c.ControllerHistory() != nil) {
			t.Errorf("g%d has a history of its own: a client's operation may have needed several groups", i)
		}
		for id := uint64(1); id <= 3; id++ {
			if _, up := c.Status(id); up && (c.Group(id) != nil) != (i > 0) || c.Store(id) != nil {
				t.Errorf("cluster %d, n%d is the wrong kind of cluster", i, id)
			}
		}
	}
	st := s.Stats()
	if st.Crashes != sum.Crashes || st.Sent != sum.Sent || st.Configs != sum.Configs || st.Crashes == 0 || st.Configs == 0 {
		t.Errorf("stats %+v do not add up to %+v", st, sum)
	}
	if h := s.History(); len(h) != st.Ops || st.Ops < 20 {
		t.Errorf("%d operations in the history, %d counted", len(h), st.Ops)
	}
	if events >= len(s.Events()) {
		t.Errorf("%d events in all, %d of them in the clusters: the clients did nothing", len(s.Events()), events)
	}
	if v := s.Violations(); len(v) != 0 {
		t.Error(v[0])
	}
}
