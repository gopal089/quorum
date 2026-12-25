package sim

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

// controllerService is the shard controller. Its clients add and remove a
// few groups, often the same ones, and read configurations.
//
// It is also the referee for what is special about the controller: every
// node must have the same configurations, and each one must follow from the
// one before it by the rules of shard.CheckChange. (Raft's own properties
// are checked as for any service.)
type controllerService struct {
	plainService
	groups  int // how many different groups there are to add and remove
	maxJoin int // the most groups one JOIN adds
	// running, if positive, says that the groups with IDs from 1 to running
	// are clusters of the same simulation, and that this controller's own
	// clients are called a1, a2, ... (see Sharded).
	running int

	// configs holds every configuration, as the first node to make it did,
	// and madeBy that node. checked is how many of them each running node
	// has been compared with.
	configs shard.History
	madeBy  []uint64
	checked map[uint64]int
}

type controllerReplica = untyped[shard.Command, shard.Result, *shard.Controller]

func newControllerService(groups, maxJoin int) *controllerService {
	return &controllerService{groups: groups, maxJoin: maxJoin, configs: shard.NewHistory(), madeBy: []uint64{0},
		checked: make(map[uint64]int)}
}

func (s *controllerService) boot(cfg replica.Config) (anyReplica, error) {
	state := shard.NewControllerWithBugs(cfg.Bugs, cfg.Raft.ID)
	m, err := replica.NewMachine(cfg, state)
	if err != nil {
		return nil, err
	}
	s.checked[cfg.Raft.ID] = 0 // what it holds now comes from its disk
	return controllerReplica{m, state}, nil
}

func (s *controllerService) pick(rng *rand.Rand, client, seq uint64) any {
	// No two JOINs name the same servers, so the checker can tell which JOIN
	// put a group into a configuration.
	servers := func(id shard.GroupID) []string {
		name := fmt.Sprintf("g%d-%d.%d", id, client, seq)
		return []string{name + "a", name + "b", name + "c"}
	}
	cmd := shard.Command{ClientID: client, Seq: seq}
	if s.running > 0 && len(s.configs) == 1 {
		// Nobody can store anything before the first JOIN, so it adds several
		// groups, or all, but at least one.
		sure := shard.GroupID(1 + rng.IntN(s.running))
		cmd.Op, cmd.Groups = shard.OpJoin, make(map[shard.GroupID][]string)
		for id := shard.GroupID(1); id <= shard.GroupID(s.running); id++ {
			if id == sure || rng.IntN(4) > 0 {
				cmd.Groups[id] = servers(id)
			}
		}
		return cmd
	}
	roll := rng.IntN(10)
	id := shard.GroupID(1 + rng.IntN(s.groups))
	switch {
	case roll < 4:
		cmd.Op, cmd.Groups = shard.OpJoin, map[shard.GroupID][]string{id: servers(id)}
		if s.maxJoin > 1 {
			for range rng.IntN(s.maxJoin) {
				more := shard.GroupID(1 + rng.IntN(s.groups))
				cmd.Groups[more] = servers(more)
			}
			// Now and then, name a server that another group has.
			there := s.configs[len(s.configs)-1].Groups
			if ids := slices.Sorted(maps.Keys(there)); len(ids) > 0 && rng.IntN(8) == 0 {
				cmd.Groups[id][1] = there[ids[rng.IntN(len(ids))]][0]
			}
		}
	case roll < 7:
		cmd.Op, cmd.Group = shard.OpLeave, id
	case roll < 9:
		cmd.Op, cmd.Num = shard.OpQuery, shard.Latest
	default:
		// Any configuration there is, or the one after the newest.
		cmd.Op, cmd.Num = shard.OpQuery, uint64(rng.IntN(len(s.configs)+1))
	}
	return cmd
}

func (*controllerService) stateName() string { return "configurations" }

// quiet: in a sharded Quorum, everybody asks the controller all the time
// whether there is anything new. Only what the admins ask is worth reading
// about.
func (s *controllerService) quiet(cmd any) bool {
	c := cmd.(shard.Command)
	return s.running > 0 && c.ReadOnly() && c.ClientID == 0
}

func (*controllerService) describe(cmd any) string { return cmd.(shard.Command).String() }

func (s *controllerService) describeEntry(data []byte) string {
	if len(data) == 0 {
		return "a no-op"
	}
	var cmd shard.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return fmt.Sprintf("%q", data)
	}
	switch {
	case cmd.ClientID == 0:
		return cmd.String()
	case s.running > 0:
		return fmt.Sprintf("a%d's %v", cmd.ClientID, cmd)
	default:
		return fmt.Sprintf("c%d's %v", cmd.ClientID, cmd)
	}
}

// isAnswer: being refused is an answer too.
func (*controllerService) isAnswer(err error) bool {
	return errors.Is(err, shard.ErrGroupExists) || errors.Is(err, shard.ErrServerInUse) ||
		errors.Is(err, shard.ErrUnknownGroup) || errors.Is(err, shard.ErrLastGroup) || errors.Is(err, shard.ErrUnknownConfig)
}

func (*controllerService) sender(data []byte) (client, seq uint64) {
	var cmd shard.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return 0, 0
	}
	return cmd.ClientID, cmd.Seq
}

func (*controllerService) describeAnswer(_, res any, err error) string {
	if err != nil {
		return "refused, " + strings.TrimPrefix(err.Error(), "shard: ")
	}
	return res.(shard.Result).String()
}

func (*controllerService) check(history []clientRecord, timeout time.Duration) checker.Result {
	return checker.CheckController(controllerHistory(history), timeout)
}

// controllerHistory puts what the clients saw in the checker's terms.
func controllerHistory(history []clientRecord) []checker.ControllerOperation {
	out := make([]checker.ControllerOperation, len(history))
	for i, r := range history {
		res, _ := r.res.(shard.Result)
		out[i] = checker.ControllerOperation{Client: r.client, Command: r.cmd.(shard.Command), Result: res, Err: r.err,
			Unknown: r.unknown, Call: r.call, Return: r.ret, Note: r.note}
	}
	return out
}

// applied compares the configurations node sn has made since it was last
// looked at with those of the other nodes, and judges the ones that no
// other node has made yet.
func (s *controllerService) applied(sim *Sim, sn *simNode, installed bool) {
	state := sn.rep.(controllerReplica).state
	if installed {
		s.checked[sn.id] = 0 // it holds the leader's configurations now
	}
	newest, err := state.Query(shard.Latest)
	if err != nil {
		sim.violation(Simulator, fmt.Sprintf("n%d has no configuration at all: %v", sn.id, err))
		return
	}
	for num := s.checked[sn.id]; num <= int(newest.Num); num++ {
		cfg, err := state.Query(uint64(num))
		if err != nil {
			sim.violation(Simulator, fmt.Sprintf("n%d has lost configuration %d: %v", sn.id, num, err))
			return
		}
		if num < len(s.configs) {
			if first := s.configs[num]; !cfg.Equal(first) {
				sim.violation(StateMachineSafety, fmt.Sprintf("n%d and n%d applied the same commands, but disagree on configuration %d: %s",
					sn.id, s.madeBy[num], num, difference(sn.id, cfg, s.madeBy[num], first)))
			}
			continue
		}
		prev := s.configs[num-1]
		if err := shard.CheckChange(prev, cfg); err != nil {
			sim.violation(Rebalancing, fmt.Sprintf("n%d made a wrong configuration: %v", sn.id, err))
		}
		s.configs, s.madeBy = append(s.configs, cfg), append(s.madeBy, sn.id)
		sim.stats.Configs++
		sim.record(Event{Kind: EvConfig, Node: sn.id, Term: sn.rep.Status().Term, Detail: describeChange(prev, cfg)})
	}
	s.checked[sn.id] = int(newest.Num) + 1
}

// describeChange says what changed from one configuration to the next.
func describeChange(prev, next shard.Config) string {
	moved := 0
	for i := range next.Shards {
		if next.Shards[i] != prev.Shards[i] {
			moved++
		}
	}
	what := "nothing"
	var joined []string
	for _, id := range slices.Sorted(maps.Keys(next.Groups)) {
		if _, ok := prev.Groups[id]; !ok {
			joined = append(joined, fmt.Sprintf("g%d", id))
		}
	}
	if len(joined) > 0 {
		what = fmt.Sprintf("%s %s over %d shards", joinAnd(joined), pick(len(joined) == 1, "joins and takes", "join and take"), moved)
	}
	for _, id := range slices.Sorted(maps.Keys(prev.Groups)) {
		if _, ok := next.Groups[id]; !ok {
			what = fmt.Sprintf("g%d leaves, and its %d shards go to the others", id, moved)
		}
	}
	return fmt.Sprintf("%v: %s", next, what)
}

// difference names one thing in which nodes a and b differ about a
// configuration.
func difference(a uint64, onA shard.Config, b uint64, onB shard.Config) string {
	for i := range onA.Shards {
		if onA.Shards[i] != onB.Shards[i] {
			return fmt.Sprintf("shard %d belongs to g%d on n%d, but to g%d on n%d", i, onA.Shards[i], a, onB.Shards[i], b)
		}
	}
	return "they list different groups or servers"
}

// Controller returns node id's shard controller, or nil if the node is down
// or the cluster runs the key-value store.
func (s *Sim) Controller(id uint64) *shard.Controller {
	if rep, ok := s.nodes[id-1].rep.(controllerReplica); ok {
		return rep.state
	}
	return nil
}
