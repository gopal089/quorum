package sim

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/shard"
)

// Simulation is a simulated run: of one cluster (*Sim) or of a whole
// sharded Quorum (*Sharded).
type Simulation interface {
	Config() Config
	Now() int
	Step()
	Run(ticks int)
	// Clusters returns the clusters that take part.
	Clusters() []*Sim
	Events() []Event
	EventLog() string
	Violations() []Event
	Stats() Stats
	CheckLinearizable(timeout time.Duration) checker.Result
}

// Start sets up the run that cfg describes: a sharded Quorum if
// Config.DataGroups is set, and one cluster otherwise.
func Start(cfg Config) (Simulation, error) {
	if cfg.DataGroups > 0 {
		s, err := NewSharded(cfg)
		if err != nil {
			return nil, err
		}
		return s, nil
	}
	s, err := New(cfg)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Clusters returns just s.
func (s *Sim) Clusters() []*Sim { return []*Sim{s} }

// Sharded runs a whole sharded Quorum: a shard controller and several data
// groups, each a cluster of its own with its own network, crashes, power
// cuts and partitions. Like a Sim, it is fully determined by its Config.
//
// Each call to Step is one tick of the clock, first for every cluster and
// then for what connects them:
//
//   - Admins, clients of the shard controller, add and remove groups all the
//     time, so shards keep moving.
//   - The leader of each group follows the configurations and hands shards
//     over to other groups, as server.Group does (see leading).
//   - The clients read and write keys, as client.Sharded does. They have to
//     find the group that serves a key while the shards move. Some start out
//     with an old configuration, or none, as clients would that have not done
//     anything for a while.
//   - An operator shuts down groups that the shard controller calls safe to
//     stop, throws their disks away, and later sets up new servers for them.
//   - Now and then a group cannot reach another group, or the shard
//     controller, for a while.
//
// On top of what a Sim watches in every cluster, a referee watches all groups
// together; see shardReferee.
type Sharded struct {
	cfg        Config
	rng        *rand.Rand
	now        int
	clock      int64 // the latest history timestamp, as in Sim
	controller *Sim
	configs    *controllerService // knows every configuration there is
	groups     []*dataGroup       // groups[i] has ID i+1
	referee    *shardReferee
	clients    []*shardedClient
	operator   operator
	cut        *linkCut // the connection between clusters that is broken now, if any
	opsStarted int
	history    []clientRecord
	events     []Event // of all clusters, in the order in which they happened
	stats      Stats   // what happened outside of the clusters
}

// dataGroup is one group of a sharded run.
type dataGroup struct {
	id      shard.GroupID
	sim     *Sim
	leaders []*leading // one per node
	backAt  int        // if the group is shut down: the tick at which it gets new servers
	stopped uint64     // the configuration that it had left with when it was last shut down
}

// linkCut is a broken connection between a group and another cluster.
type linkCut struct {
	a, b  shard.GroupID // b is NoGroup for the shard controller
	until int
}

// NewSharded creates a simulator of a sharded Quorum with cfg.DataGroups
// groups. Zero fields in cfg get their defaults.
func NewSharded(cfg Config) (*Sharded, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.DataGroups == 0 {
		return nil, errors.New("sim: NewSharded needs DataGroups; use New for a single cluster")
	}
	s := &Sharded{cfg: cfg, rng: rand.New(rand.NewPCG(uint64(cfg.Seed), 0xA0761D6478BD642F))}
	s.referee = newShardReferee(s)

	// Every cluster gets the same settings, and a seed of its own.
	cluster := func(name string, service service, clients int, rate float64, giveUpAfter int) (*Sim, error) {
		c := cfg
		c.Seed = int64(s.rng.Uint64() >> 1)
		c.DataGroups = 0
		c.Clients, c.OpRate, c.GiveUpAfter = clients, rate, giveUpAfter
		sim, err := newCluster(c, service)
		if err != nil {
			return nil, err
		}
		sim.name = name
		sim.tell = func(e Event) { s.events = append(s.events, e) }
		return sim, nil
	}
	s.configs = newControllerService(cfg.Groups, cfg.MaxJoin)
	s.configs.running = cfg.DataGroups
	var err error
	if s.controller, err = cluster("controller", s.configs, cfg.Admins, cfg.AdminRate, cfg.GiveUpAfter); err != nil {
		return nil, err
	}
	for i, c := range s.controller.clients {
		c.name = fmt.Sprintf("a%d", i+1)
	}
	for i := range cfg.DataGroups {
		g := &dataGroup{id: shard.GroupID(i + 1)}
		if g.sim, err = cluster(fmt.Sprintf("g%d", g.id), &groupService{id: g.id, referee: s.referee}, 0, 0, cfg.GroupTimeout); err != nil {
			return nil, err
		}
		s.groups = append(s.groups, g)
	}
	for _, g := range s.groups {
		for node := uint64(1); node <= uint64(cfg.Nodes); node++ {
			g.leaders = append(g.leaders, s.newLeading(g, node))
		}
	}
	for i := range cfg.Clients {
		s.clients = append(s.clients, s.newClient(i))
	}
	s.operator.agent = s.controller.addAgent("operator", s.operated)
	return s, nil
}

// official returns configuration num as the shard controller made it, or
// false if there is no such configuration yet.
func (s *Sharded) official(num uint64) (shard.Config, bool) {
	if num >= uint64(len(s.configs.configs)) {
		return shard.Config{}, false
	}
	return s.configs.configs[num], true
}

func (s *Sharded) newest() shard.Config { return s.configs.configs[len(s.configs.configs)-1] }

// Config returns the settings of the run, with defaults filled in.
func (s *Sharded) Config() Config { return s.cfg }

// Now returns the current tick.
func (s *Sharded) Now() int { return s.now }

// Clusters returns the shard controller and then the data groups, by ID.
func (s *Sharded) Clusters() []*Sim {
	out := []*Sim{s.controller}
	for _, g := range s.groups {
		out = append(out, g.sim)
	}
	return out
}

// Run advances the simulation by the given number of ticks.
func (s *Sharded) Run(ticks int) {
	for range ticks {
		s.Step()
	}
}

// RunUntil steps until cond returns true (checked before each tick) or
// maxTicks pass. It reports whether cond became true.
func (s *Sharded) RunUntil(cond func() bool, maxTicks int) bool {
	for range maxTicks {
		if cond() {
			return true
		}
		s.Step()
	}
	return cond()
}

// Step advances the simulation by one tick.
func (s *Sharded) Step() {
	s.now++
	s.updateCut()
	for _, c := range s.Clusters() {
		c.Step()
	}
	for _, g := range s.groups {
		for _, l := range g.leaders {
			s.lead(l)
		}
	}
	for _, c := range s.clients {
		s.runClient(c)
	}
	s.operate()
}

// calm reports whether the chaos has stopped (Config.CalmAt).
func (s *Sharded) calm() bool { return s.cfg.CalmAt > 0 && s.now >= s.cfg.CalmAt }

func (s *Sharded) stamp() int64 {
	s.clock = max(s.clock+1, int64(s.now)*stampsPerTick)
	return s.clock
}

// ---- broken connections between clusters ----

// updateCut mends the broken connection when its time is up, and may break
// another one.
func (s *Sharded) updateCut() {
	if s.cut != nil {
		if s.now >= s.cut.until || s.calm() {
			s.cut = nil
			s.record(networkLabel, Event{Kind: EvHeal})
		}
		return
	}
	if s.calm() || s.cfg.PartitionRate == 0 || s.rng.Float64() >= s.cfg.PartitionRate {
		return
	}
	a := 1 + s.rng.IntN(len(s.groups))
	b := s.rng.IntN(len(s.groups)) // 0 is the shard controller
	if b >= a {
		b++
	}
	d := s.cfg.MinPartition + s.rng.IntN(s.cfg.MaxPartition-s.cfg.MinPartition+1)
	s.cut = &linkCut{a: shard.GroupID(a), b: shard.GroupID(b), until: s.now + d}
	s.stats.Partitions++
	other := "the shard controller"
	if b != 0 {
		other = fmt.Sprintf("g%d", b)
	}
	s.record(networkLabel, Event{Kind: EvPartition, Detail: fmt.Sprintf("g%d and %s cannot reach each other (for %d ticks)", a, other, d)})
}

// connected reports whether two clusters can reach each other. b is NoGroup
// for the shard controller.
func (s *Sharded) connected(a, b shard.GroupID) bool {
	return s.cut == nil || !(s.cut.a == a && s.cut.b == b || s.cut.a == b && s.cut.b == a)
}

// ---- the operator ----

// operator is the person who runs the data groups' servers. Once the shard
// controller says that a group can be stopped, the operator may shut the
// group down for good and throw its disks away. A while later, the operator
// sets up new servers for it, with empty disks, so that it can join again.
type operator struct {
	agent  *simClient // speaks for the operator at the shard controller
	asking bool
	next   int // the tick at which to ask again
}

// operateEvery is how many ticks pass before the operator looks at the
// groups again, and rebuildTime the most ticks a group stays shut down.
const (
	operateEvery = 15
	rebuildTime  = 80
)

func (s *Sharded) operate() {
	for _, g := range s.groups {
		if g.sim.off && s.now >= g.backAt {
			s.referee.newServers(g)
			g.sim.startNew()
		}
	}
	if o := &s.operator; !o.asking && s.now >= o.next && !s.calm() {
		o.asking = true
		s.controller.ask(o.agent, o.agent.seq+1, shard.Command{Op: shard.OpGroups})
	}
}

// operated takes the shard controller's answer to the operator.
func (s *Sharded) operated(resp *clientResponse) {
	s.operator.asking, s.operator.next = false, s.now+operateEvery
	if resp == nil || resp.err != nil || s.calm() {
		return
	}
	progress := resp.res.(shard.Result).Groups
	for _, g := range s.groups {
		p := progress[g.id]
		if !p.SafeToStop || p.Left == g.stopped || g.sim.off || s.rng.IntN(2) == 0 {
			continue // not yet, or it has not even been back since the last time
		}
		if _, back := s.newest().Groups[g.id]; back {
			continue // the operator knows that the group has joined again in the meantime
		}
		s.stats.Retired++
		g.stopped = p.Left
		s.referee.shutDown(g)
		g.sim.shutDown("the shard controller says that nobody needs this group any more")
		g.backAt = s.now + 1 + s.rng.IntN(rebuildTime)
	}
}

// ---- results ----

// The Event.Cluster of what happens outside of the clusters: what the
// clients do between their requests, and which clusters cannot reach each
// other.
const (
	clientsLabel = "clients"
	networkLabel = "network"
)

func (s *Sharded) record(label string, e Event) {
	e.Tick, e.Cluster = s.now, label
	s.events = append(s.events, e)
}

// Events returns everything notable that has happened so far, in all
// clusters.
func (s *Sharded) Events() []Event { return slices.Clone(s.events) }

// EventLog returns the events as text, one per line.
func (s *Sharded) EventLog() string { return eventLog(s.events) }

// Story is EventLog without the events that are marked as quiet. It also
// returns how many those are.
func (s *Sharded) Story() (story string, left int) {
	loud := slices.DeleteFunc(s.Events(), func(e Event) bool { return e.Quiet })
	return eventLog(loud), len(s.events) - len(loud)
}

// Violations returns the safety violations seen so far.
func (s *Sharded) Violations() []Event { return violations(s.events) }

// Stats returns counters for the run so far. Ops, OpsDone and OpsUnknown
// count the clients' operations on keys, however many requests each took;
// everything else is added up over all clusters.
func (s *Sharded) Stats() Stats {
	st := s.stats
	for _, c := range s.Clusters() {
		st.addCluster(c.stats)
	}
	return st
}

// addCluster adds what happened in one cluster of a sharded Quorum.
func (st *Stats) addCluster(c Stats) {
	st.Sent += c.Sent
	st.Dropped += c.Dropped
	st.Partitioned += c.Partitioned
	st.LostToCrash += c.LostToCrash
	st.Delivered += c.Delivered
	st.Elections += c.Elections
	st.Crashes += c.Crashes
	st.PowerCuts += c.PowerCuts
	st.Partitions += c.Partitions
	st.Truncated += c.Truncated
	st.Retries += c.Retries
	st.Repeated += c.Repeated
	st.Configs += c.Configs
	st.Snapshots += c.Snapshots
	st.Installs += c.Installs
	st.SnapshotPowerCuts += c.SnapshotPowerCuts
}

// History returns every client operation on a key so far, in the order they
// were started. Operations still waiting for an answer are marked Unknown.
func (s *Sharded) History() []checker.Operation { return kvHistory(ended(s.history)) }

// CheckLinearizable checks everything the clients saw so far, giving up
// after timeout (0 means no limit): the operations on keys, which all groups
// together must answer like a single copy of the data, and what the shard
// controller told everybody who asked. If one of the two is wrong, the
// result is about that one; otherwise it counts the operations of both.
func (s *Sharded) CheckLinearizable(timeout time.Duration) checker.Result {
	data := checker.Check(s.History(), timeout)
	if !data.Linearizable {
		return data
	}
	configs := s.controller.CheckLinearizable(timeout)
	if !configs.Linearizable {
		return configs
	}
	data.Operations += configs.Operations
	data.TimedOut = data.TimedOut || configs.TimedOut
	return data
}

// Converged reports whether every cluster has converged (see
// Sim.Converged), and every group has finished the newest configuration.
// Groups that are shut down do not count, unless they are in it.
func (s *Sharded) Converged() bool {
	if !s.controller.Converged() {
		return false
	}
	newest := s.newest()
	for _, g := range s.groups {
		if g.sim.off {
			if _, needed := newest.Groups[g.id]; needed {
				return false
			}
			continue
		}
		if !g.sim.Converged() {
			return false
		}
		state := s.referee.states[g.id-1]
		if !state.Settled() || state.ConfigNum() != newest.Num && (newest.Num == 0 || state.ID() != shard.NoGroup || newest.Groups[g.id] != nil) {
			return false
		}
	}
	return true
}

// Data returns what each group stores, by key, as its log says. A shard that
// is on its way from one group to another can be in both.
func (s *Sharded) Data() map[shard.GroupID]map[string]string {
	out := make(map[shard.GroupID]map[string]string)
	for _, g := range s.groups {
		out[g.id] = make(map[string]string)
		for i := range shard.Count {
			if store := s.referee.states[g.id-1].Shard(i); store != nil {
				for key, value := range contents(store) {
					out[g.id][key] = value
				}
			}
		}
	}
	return out
}

// contents returns the keys and values of a store.
func contents(store *kv.Store) map[string]string {
	out := make(map[string]string)
	for _, key := range store.Keys() {
		if res, err := store.Apply(kv.Command{Op: kv.OpGet, Key: key}); err == nil && res.Found {
			out[key] = string(res.Value)
		}
	}
	return out
}

// Configs returns every configuration the shard controller has made so far,
// by number.
func (s *Sharded) Configs() shard.History { return slices.Clone(s.configs.configs) }

// GroupConfig returns the number of the configuration that a group is at, as
// its log says, and whether it has finished it.
func (s *Sharded) GroupConfig(id shard.GroupID) (num uint64, finished bool) {
	state := s.referee.states[id-1]
	return state.ConfigNum(), state.Settled()
}

// leads reports whether a node runs and believes that it is the leader.
func leads(sn *simNode) bool { return sn.rep != nil && sn.rep.Status().Role == raft.Leader }
