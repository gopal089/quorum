package sim

import (
	"errors"
	"fmt"

	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// shardedClient is a client of a sharded Quorum. It runs one operation at a
// time, with one sequence of numbers for all groups, and finds the right
// group with a shard.Finder, as client.Sharded does.
type shardedClient struct {
	idx    int // 0-based; its client ID is idx+1
	seq    uint64
	finder shard.Finder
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
	step     *shard.Step // what to do next, once next has come
	next     int         // the tick at which to go on, if it is not waiting for an answer
	waiting  bool        // for an answer from the shard controller or a group
	asked    shard.Command
	wait     int // how long to wait the next time things do not work out
}

func (s *Sharded) newClient(idx int) *shardedClient {
	c := &shardedClient{idx: idx}
	name := fmt.Sprintf("c%d", idx+1)
	c.atController = s.controller.addAgent(name, func(resp *clientResponse) { s.configured(c, resp) })
	for _, g := range s.groups {
		c.atGroup = append(c.atGroup, g.sim.addAgent(name, func(resp *clientResponse) { s.answered(c, g, resp) }))
	}
	return c
}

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

	i := shard.Of(cmd.Key)
	switch s.rng.IntN(4) {
	case 0: // as if it were a new client, which knows nothing yet
		c.finder = shard.Finder{}
	case 1: // as if it had not done anything for a long time
		c.finder = shard.Finder{}
		if old := uint64(s.rng.IntN(len(s.configs.configs))); old > 0 {
			c.finder.Look(i)
			c.finder.Heard(shard.Command{Op: shard.OpQuery, Num: shard.Latest}, shard.Result{Config: s.configs.configs[old]}, nil)
		}
	}
	c.finder.Look(i)
	s.goOn(c)
}

// goOn does the next step of a client's operation: a question to the shard
// controller, or the request to the group that should serve the key.
func (s *Sharded) goOn(c *shardedClient) {
	op := c.op
	i := shard.Of(op.cmd.Key)
	if op.step == nil {
		step := c.finder.Next()
		op.step = &step
		if step.Wait {
			op.next = s.now + op.backoff()
			s.route(c, fmt.Sprintf("waits a moment, because nobody serves shard %d right now", i))
			return
		}
	}
	step := *op.step
	op.step, op.waiting = nil, true
	if step.Group == shard.NoGroup {
		op.asked = step.Ask
		s.controller.ask(c.atController, c.atController.seq+1, step.Ask)
		return
	}
	s.route(c, fmt.Sprintf("asks g%d for shard %d, going by configuration %d", step.Group, i, step.Config))
	s.groups[step.Group-1].sim.ask(c.atGroup[step.Group-1], op.cmd.Seq, group.Command{KV: op.cmd})
}

// route records what a client decided to do.
func (s *Sharded) route(c *shardedClient, detail string) {
	s.record(clientsLabel, Event{Kind: EvRoute, Client: c.idx + 1, Detail: detail})
}

var errNoAnswer = errors.New("no answer")

// configured takes the shard controller's answer to a client.
func (s *Sharded) configured(c *shardedClient, resp *clientResponse) {
	op := c.op
	op.waiting = false
	if resp == nil {
		c.finder.Heard(op.asked, shard.Result{}, errNoAnswer)
		return
	}
	res, _ := resp.res.(shard.Result)
	c.finder.Heard(op.asked, res, resp.err)
}

// answered takes a group's answer to a client.
func (s *Sharded) answered(c *shardedClient, g *dataGroup, resp *clientResponse) {
	op := c.op
	op.waiting = false
	var wrong *group.WrongGroupError
	switch {
	case resp == nil: // the group did not answer in time
		c.finder.Silent()
	case errors.As(resp.err, &wrong):
		s.stats.WrongGroup++
		c.atGroup[g.id-1].leader = 0 // it may have been a leader that has lost its job without knowing
		c.finder.Refused(wrong.Config)
	default:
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
	s.record(clientsLabel, Event{Kind: EvClientGaveUp, Client: c.idx + 1,
		Detail: fmt.Sprintf("%s (request #%d) after %d ticks", describeCommand(op.cmd), c.seq, s.now-op.started)})
}

// ClientsBusy returns how many clients are in the middle of an operation,
// admins included.
func (s *Sharded) ClientsBusy() int {
	n := 0
	for _, c := range s.clients {
		if c.op != nil {
			n++
		}
	}
	for _, c := range s.controller.clients {
		if !c.manual && c.op != nil {
			n++
		}
	}
	return n
}
