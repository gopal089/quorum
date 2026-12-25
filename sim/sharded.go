package sim

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/group"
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
// cuts and partitions, and clients that have to find the right group for
// every key. Like a Sim, it is fully determined by its Config.
//
// Each call to Step is one tick of the clock, first for every cluster and
// then for what connects them:
//
//   - Admins, clients of the shard controller, add and remove groups. The
//     first JOIN names only groups that take part in the run. Later ones may
//     name others, which nobody can reach.
//   - The leader of a group that has no configuration yet asks the shard
//     controller for the one in use, and puts it into the group's log, as
//     server.Group does.
//   - The clients work like client.Sharded: they read a configuration, send
//     each request to the group that owns the key, and read the
//     configuration again and retry if the group refuses. But half of the
//     time they take the newest configuration instead of the one in use, as
//     a client would that knows no better. So there are always requests that
//     reach the wrong group, and must be refused there.
//
// On top of what a Sim watches in every cluster, it checks ShardOwnership:
// groups go by the configuration in use, exactly as the shard controller
// made it, and serve and store only keys of the shards it gives them.
type Sharded struct {
	cfg        Config
	rng        *rand.Rand
	now        int
	clock      int64 // the latest history timestamp, as in Sim
	controller *Sim
	configs    *controllerService // knows every configuration there is
	groups     []*dataGroup       // groups[i] has ID i+1
	clients    []*shardedClient
	opsStarted int
	history    []clientRecord
	events     []Event // of all clusters, in the order in which they happened
	stats      Stats   // only what the clients did
}

// dataGroup is one group of a sharded run.
type dataGroup struct {
	id      shard.GroupID
	sim     *Sim
	service *groupService
	pollers []*poller // one per node
}

// poller is the part of a data group's node that gets the group its
// configuration.
type poller struct {
	node  uint64
	agent *simClient   // speaks for it at the shard controller
	asked anyReplica   // the node's replica when it asked; nil if it waits for no answer
	got   shard.Config // the answer, or number 0
	next  int          // the tick at which it may ask again
}

// pollEvery is how many ticks a group waits before it asks the shard
// controller for a configuration again.
const pollEvery = 10

// shardedClient is a client of a sharded Quorum. It runs one operation at a
// time, with one sequence of numbers for all groups.
type shardedClient struct {
	idx    int // 0-based; its client ID is idx+1
	seq    uint64
	config shard.Config // the configuration it goes by; number 0 if it has to read one
	op     *shardedOp

	atController *simClient   // speaks for it at the shard controller
	atGroup      []*simClient // and at each group
}

// shardedOp is the operation a sharded client is working on.
type shardedOp struct {
	cmd      kv.Command
	hist     int // its index in Sharded.history
	started  int
	giveUpAt int
	waiting  bool // for an answer from the shard controller or a group
	next     int  // the tick at which to go on, if it is not waiting
	wait     int  // how long to wait the next time things do not work out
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
		name := fmt.Sprintf("g%d", g.id)
		g.service = newGroupService(g.id, s.official)
		if g.sim, err = cluster(name, g.service, 0, 0, cfg.GroupTimeout); err != nil {
			return nil, err
		}
		for node := uint64(1); node <= uint64(cfg.Nodes); node++ {
			p := &poller{node: node}
			p.agent = s.controller.addAgent(fmt.Sprintf("%s-n%d", name, node), func(resp *clientResponse) { s.polled(p, resp) })
			g.pollers = append(g.pollers, p)
		}
		s.groups = append(s.groups, g)
	}
	for i := range cfg.Clients {
		c := &shardedClient{idx: i}
		name := fmt.Sprintf("c%d", i+1)
		c.atController = s.controller.addAgent(name, func(resp *clientResponse) { s.configured(c, resp) })
		for _, g := range s.groups {
			c.atGroup = append(c.atGroup, g.sim.addAgent(name, func(resp *clientResponse) { s.answered(c, g, resp) }))
		}
		s.clients = append(s.clients, c)
	}
	return s, nil
}

// official returns the configuration in use as the shard controller made
// it, or false if there is none yet.
func (s *Sharded) official() (shard.Config, bool) {
	if len(s.configs.configs) <= int(shard.InUse) {
		return shard.Config{}, false
	}
	return s.configs.configs[shard.InUse], true
}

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
	for _, c := range s.Clusters() {
		c.Step()
	}
	for _, g := range s.groups {
		for _, p := range g.pollers {
			s.poll(g, p)
		}
	}
	for _, c := range s.clients {
		s.runClient(c)
	}
}

// calm reports whether the chaos has stopped (Config.CalmAt).
func (s *Sharded) calm() bool { return s.cfg.CalmAt > 0 && s.now >= s.cfg.CalmAt }

// ---- how a group gets its configuration ----

// poll lets a node of a data group ask the shard controller for the
// configuration in use, if it leads the group and the group has none, and
// put what it got into the group's log.
func (s *Sharded) poll(g *dataGroup, p *poller) {
	sn := g.sim.nodes[p.node-1]
	if p.asked != nil && sn.rep != p.asked { // the node that asked has crashed
		s.controller.cancel(p.agent)
		p.asked, p.got, p.next = nil, shard.Config{}, 0
	}
	if sn.rep == nil || sn.rep.(groupReplica).state.Config().Num != 0 {
		return
	}
	if p.got.Num != 0 {
		g.sim.submit(sn, group.Command{Adopt: &group.Adoption{Group: g.id, Config: p.got}}, nil)
		p.asked, p.got, p.next = nil, shard.Config{}, s.now+pollEvery
		return
	}
	if p.asked == nil && s.now >= p.next && sn.rep.Status().Role == raft.Leader {
		p.asked = sn.rep
		s.controller.ask(p.agent, p.agent.seq+1, shard.Command{Op: shard.OpQuery, Num: shard.InUse})
	}
}

// polled takes the shard controller's answer to a poller.
func (s *Sharded) polled(p *poller, resp *clientResponse) {
	if resp == nil || resp.err != nil { // no answer, or no such configuration yet
		p.asked, p.next = nil, s.now+pollEvery
		return
	}
	p.got = resp.res.(shard.Result).Config // for the next call of poll, if the node still runs
}

// ---- clients ----

// runClient lets a client start an operation, go on with it, or give up.
func (s *Sharded) runClient(c *shardedClient) {
	op := c.op
	switch {
	case op == nil:
		if s.calm() || (s.cfg.MaxOps > 0 && s.opsStarted >= s.cfg.MaxOps) || s.cfg.OpRate == 0 || s.rng.Float64() >= s.cfg.OpRate {
			return
		}
		s.startOp(c)
	case s.now >= op.giveUpAt:
		s.giveUp(c)
	case !op.waiting && s.now >= op.next:
		s.goOn(c)
	}
}

func (s *Sharded) startOp(c *shardedClient) {
	c.seq++
	s.opsStarted++
	s.stats.Ops++
	cmd := kvService{keys: s.cfg.Keys}.pick(s.rng, uint64(c.idx+1), c.seq).(kv.Command)
	s.history = append(s.history, clientRecord{client: c.idx, cmd: cmd, call: s.stamp(),
		note: fmt.Sprintf("c%d request #%d, started at tick %d", c.idx+1, c.seq, s.now)})
	c.op = &shardedOp{cmd: cmd, hist: len(s.history) - 1, started: s.now, giveUpAt: s.now + s.cfg.GiveUpAfter, wait: 1}
	if s.rng.IntN(4) == 0 {
		c.config = shard.Config{} // as if it were a new client, which knows nothing yet
	}
	s.goOn(c)
}

func (s *Sharded) stamp() int64 {
	s.clock = max(s.clock+1, int64(s.now)*stampsPerTick)
	return s.clock
}

// goOn does the next step of a client's operation: reading a configuration,
// or sending the request to the group that owns the key according to it.
func (s *Sharded) goOn(c *shardedClient) {
	op := c.op
	i := shard.Of(op.cmd.Key)
	if c.config.Num == 0 {
		num, which := shard.InUse, "the configuration in use"
		if s.rng.IntN(2) == 0 {
			num, which = shard.Latest, "the newest configuration"
		}
		op.waiting = true
		s.route(c, fmt.Sprintf("needs shard %d for %s, and reads %s to find its group", i, describeCommand(op.cmd), which))
		s.controller.ask(c.atController, c.atController.seq+1, shard.Command{Op: shard.OpQuery, Num: num})
		return
	}
	owner := c.config.Shards[i]
	switch {
	case owner == shard.NoGroup:
		s.route(c, fmt.Sprintf("finds nobody who owns shard %d in configuration %d", i, c.config.Num))
		c.config, op.next = shard.Config{}, s.now+op.backoff()
	case int(owner) > len(s.groups):
		s.route(c, fmt.Sprintf("asks g%d, the owner of shard %d in configuration %d, but no such group is running", owner, i, c.config.Num))
		c.config, op.next = shard.Config{}, s.now+s.cfg.RequestTimeout
	default:
		s.route(c, fmt.Sprintf("asks g%d, the owner of shard %d in configuration %d", owner, i, c.config.Num))
		op.waiting = true
		s.groups[owner-1].sim.ask(c.atGroup[owner-1], op.cmd.Seq, group.Command{KV: op.cmd})
	}
}

// route records what a client decided to do.
func (s *Sharded) route(c *shardedClient, detail string) {
	s.record(Event{Kind: EvRoute, Client: c.idx + 1, Detail: detail})
}

// configured takes the shard controller's answer to a client.
func (s *Sharded) configured(c *shardedClient, resp *clientResponse) {
	op := c.op
	op.waiting = false
	if resp != nil && resp.err == nil {
		c.config = resp.res.(shard.Result).Config
	}
	if c.config.Num == 0 { // no answer, or no groups yet
		op.next = s.now + op.backoff()
	}
}

// answered takes a group's answer to a client.
func (s *Sharded) answered(c *shardedClient, g *dataGroup, resp *clientResponse) {
	op := c.op
	op.waiting = false
	switch {
	case resp == nil: // the group did not answer in time
		c.config = shard.Config{}
	case resp.err != nil: // wrong group
		s.stats.WrongGroup++
		c.config = shard.Config{}
		op.next = s.now + op.backoff()
	default:
		official, known := s.official()
		if why := g.service.notOurs(op.cmd.Key, official, known); why != "" {
			g.sim.violation(ShardOwnership, fmt.Sprintf("n%d of g%d answered c%d's %s, but %s",
				resp.from, g.id, c.idx+1, describeCommand(op.cmd), why))
		}
		h := &s.history[op.hist]
		h.ret, h.res = s.stamp(), resp.res.(group.Result).KV
		h.note += fmt.Sprintf(", answered at tick %d by g%d's n%d", s.now, g.id, resp.from)
		s.stats.OpsDone++
		c.op = nil
	}
}

// backoff returns how many ticks to wait before trying again: 1 at first,
// then twice as long each time, up to 16.
func (op *shardedOp) backoff() int {
	wait := op.wait
	op.wait = min(2*op.wait, 16)
	return wait
}

// giveUp ends a client's operation without an answer.
func (s *Sharded) giveUp(c *shardedClient) {
	op := c.op
	s.controller.cancel(c.atController)
	for i, agent := range c.atGroup {
		s.groups[i].sim.cancel(agent)
	}
	h := &s.history[op.hist]
	h.unknown = true
	h.note += fmt.Sprintf(", given up at tick %d", s.now)
	s.stats.OpsUnknown++
	c.op = nil
	s.record(Event{Kind: EvClientGaveUp, Client: c.idx + 1,
		Detail: fmt.Sprintf("%s (request #%d) after %d ticks", describeCommand(op.cmd), c.seq, s.now-op.started)})
}

// ClientsBusy returns how many clients are in the middle of an operation,
// admins included.
func (s *Sharded) ClientsBusy() int {
	n := s.controller.ClientsBusy()
	for _, c := range s.clients {
		if c.op != nil {
			n++
		}
	}
	return n
}

// ---- results ----

// clientsLabel is the Event.Cluster of what the clients do between their
// requests to one cluster or another.
const clientsLabel = "clients"

func (s *Sharded) record(e Event) {
	e.Tick, e.Cluster = s.now, clientsLabel
	s.events = append(s.events, e)
}

// Events returns everything notable that has happened so far, in all
// clusters.
func (s *Sharded) Events() []Event { return slices.Clone(s.events) }

// EventLog returns the events as text, one per line.
func (s *Sharded) EventLog() string { return eventLog(s.events) }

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
// Sim.Converged) and, once there is a configuration in use, all nodes of all
// groups go by it.
func (s *Sharded) Converged() bool {
	for _, c := range s.Clusters() {
		if !c.Converged() {
			return false
		}
	}
	if _, ok := s.official(); !ok {
		return true
	}
	for _, g := range s.groups {
		for _, sn := range g.sim.nodes {
			if sn.rep.(groupReplica).state.Config().Num == 0 {
				return false
			}
		}
	}
	return true
}

// Data returns what all groups together store, as their most up-to-date
// running nodes have it: each key's value, by the group that has it.
func (s *Sharded) Data() map[shard.GroupID]map[string]string {
	out := make(map[shard.GroupID]map[string]string)
	for _, g := range s.groups {
		out[g.id] = make(map[string]string)
		var best *simNode
		var applied uint64
		for _, sn := range g.sim.nodes {
			if sn.rep != nil && (best == nil || sn.rep.Status().Applied > applied) {
				best, applied = sn, sn.rep.Status().Applied
			}
		}
		if best == nil {
			continue
		}
		for i := range shard.Count {
			store := best.rep.(groupReplica).state.Shard(i)
			if store == nil {
				continue
			}
			for _, key := range store.Keys() {
				if res, err := store.Apply(kv.Command{Op: kv.OpGet, Key: key}); err == nil && res.Found {
					out[g.id][key] = string(res.Value)
				}
			}
		}
	}
	return out
}

// Configs returns every configuration the shard controller has made so far,
// by number.
func (s *Sharded) Configs() shard.History { return slices.Clone(s.configs.configs) }
