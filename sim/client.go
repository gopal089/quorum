package sim

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/replica"
)

// simClient is a simulated client. Like the real client library, it runs
// one operation at a time, sends it to the node it believes is the leader,
// follows redirects, resends the same request (same client ID and sequence
// number) when it hears nothing, and eventually gives up, leaving the
// outcome unknown.
type simClient struct {
	idx    int    // 0-based; its client ID is idx+1
	name   string // how the story calls it; if empty, c1, c2, ... by idx
	seq    uint64 // sequence number of its latest request
	leader uint64 // the node it believes leads, or 0
	next   int    // round-robin position when it does not know the leader
	op     *clientOp
	manual bool // it only runs the operations given to StartOp or ask
	// done, if set, is told how each operation ended: with an answer, or
	// with nil if the client gave up.
	done func(*clientResponse)
	// cut, if set, reports whether the client cannot reach this cluster right
	// now, nor the cluster the client.
	cut func() bool
}

func (c *simClient) label() string {
	if c.name != "" {
		return c.name
	}
	return fmt.Sprintf("c%d", c.idx+1)
}

// clientOp is the operation a client is working on.
type clientOp struct {
	cmd      any  // a command of the service
	hist     int  // its index in Sim.history
	started  int  // tick
	sentAt   int  // tick the request was last sent
	retryAt  int  // tick at which to resend if no answer came
	noLeader bool // the last answer was "no leader known yet"
	giveUpAt int  // tick at which to give up
	target   uint64
}

type clientRequest struct {
	client int
	seq    uint64
	cmd    any
	to     uint64
}

type clientResponse struct {
	client int
	seq    uint64
	from   uint64
	res    any
	err    error
}

// runClients lets each client start, resend or give up on an operation.
func (s *Sim) runClients() {
	for _, c := range s.clients {
		if c.op != nil {
			switch {
			case s.now >= c.op.giveUpAt:
				s.giveUp(c)
			case s.now >= c.op.retryAt:
				s.stats.Retries++
				c.leader = 0 // whoever we were waiting on did not answer
				s.sendRequest(c, true)
			}
			continue
		}
		if c.manual || s.calm() || (s.cfg.MaxOps > 0 && s.opsStarted >= s.cfg.MaxOps) {
			continue
		}
		if s.cfg.OpRate > 0 && s.rng.Float64() < s.cfg.OpRate {
			s.startOp(c)
		}
	}
}

// startOp picks a random operation and sends it.
func (s *Sim) startOp(c *simClient) {
	s.opsStarted++
	s.beginOp(c, s.service.pick(s.rng, uint64(c.idx+1), c.seq+1))
}

// beginOp writes down cmd, the client's next request, and sends it.
func (s *Sim) beginOp(c *simClient, cmd any) {
	c.seq++
	s.stats.Ops++
	s.history = append(s.history, clientRecord{client: c.idx, cmd: cmd, call: s.stamp(),
		note: fmt.Sprintf("%s request #%d, sent at tick %d", c.label(), c.seq, s.now)})
	c.op = &clientOp{cmd: cmd, hist: len(s.history) - 1, started: s.now, giveUpAt: s.now + s.cfg.GiveUpAfter}
	s.sendRequest(c, false)
}

// addAgent adds a client that acts for somebody outside this cluster: it
// only sends what it is given with ask, and hands the outcome to done.
func (s *Sim) addAgent(name string, done func(*clientResponse)) *simClient {
	c := &simClient{idx: len(s.clients), next: len(s.clients), name: name, manual: true, done: done}
	s.clients = append(s.clients, c)
	return c
}

// ask makes an agent send cmd as its request number seq. The number may be
// that of an earlier request, which this one then repeats.
func (s *Sim) ask(c *simClient, seq uint64, cmd any) {
	c.seq = seq - 1
	s.beginOp(c, cmd)
}

// cancel makes an agent stop waiting for the answer to its request.
func (s *Sim) cancel(c *simClient) {
	if c.op == nil {
		return
	}
	h := &s.history[c.op.hist]
	h.unknown = true
	h.note += fmt.Sprintf(", not waited for after tick %d", s.now)
	s.stats.OpsUnknown++
	c.op = nil
}

// recordClient records something that client c did or was told about cmd.
func (s *Sim) recordClient(c *simClient, kind EventKind, node uint64, cmd any, detail string) {
	s.record(Event{Kind: kind, Client: c.idx + 1, Who: c.name, Node: node, Quiet: s.service.quiet(cmd), Detail: detail})
}

// sendRequest sends the client's current request to the leader it believes
// in, or to the next node in turn.
func (s *Sim) sendRequest(c *simClient, retry bool) {
	target := c.leader
	if target == 0 {
		target = uint64(c.next%s.cfg.Nodes + 1)
		c.next++
	}
	op := c.op
	why := fmt.Sprintf("heard nothing about request #%d for %d ticks", c.seq, s.now-op.sentAt)
	if op.noLeader {
		why = fmt.Sprintf("was told no leader is known yet, so after a short wait it asks about request #%d", c.seq)
	}
	op.target, op.sentAt, op.noLeader = target, s.now, false
	op.retryAt = s.now + s.cfg.RequestTimeout
	if retry {
		s.recordClient(c, EvClientRetry, target, op.cmd, fmt.Sprintf("%s and sends it again, to n%d", why, target))
	} else {
		s.recordClient(c, EvClientStart, target, op.cmd, fmt.Sprintf("%s (request #%d)", s.service.describe(op.cmd), c.seq))
	}
	s.send(envelope{req: &clientRequest{client: c.idx, seq: c.seq, cmd: op.cmd, to: target}})
}

// deliverRequest hands a client request to a node's replica.
func (s *Sim) deliverRequest(req *clientRequest) {
	if s.cutOff(req.client) {
		return
	}
	sn := s.nodes[req.to-1]
	if sn.rep == nil {
		s.stats.LostToCrash++
		return
	}
	s.stats.Delivered++
	s.submit(sn, req.cmd, &ticketInfo{client: req.client, seq: req.seq, cmd: req.cmd})
}

// cutOff reports whether a client cannot reach this cluster right now, so
// that a message from it or to it is lost.
func (s *Sim) cutOff(client int) bool {
	if c := s.clients[client]; c.cut == nil || !c.cut() {
		return false
	}
	s.stats.Partitioned++
	return true
}

// submit hands a command to a node's replica: a client's request, or, if
// from is nil, something the node itself wants in the log.
func (s *Sim) submit(sn *simNode, cmd any, from *ticketInfo) {
	s.nextTicket++
	t := s.nextTicket
	what, whose := s.service.describe(cmd), "its own"
	if from != nil {
		sn.tickets[t] = *from
		what, whose = s.clients[from.client].label()+"'s "+what, "a client's"
	}
	before := sn.rep.Status()
	if resp := sn.rep.Submit(t, cmd); resp != nil {
		s.respond(sn, *resp)
	} else {
		st := sn.rep.Status()
		ev := Event{Kind: EvPropose, Node: sn.id, Term: st.Term, First: st.LastIndex, Last: st.LastIndex, Quiet: s.service.quiet(cmd), Detail: what}
		// A crash in the middle of a client's request: before the new entry
		// is saved, or after it is saved and sent but before it commits.
		early, late := " right after taking "+whose+" request into its log, before saving it",
			" right after saving and sending "+whose+" new entry, before it could commit"
		if st.LastIndex == before.LastIndex { // a read, answered with ReadIndex
			ev.Kind, ev.First, ev.Last = EvRead, 0, 0
			early, late = " right after accepting a client's read", " right after accepting a client's read"
		}
		s.record(ev)
		if s.cfg.ClientCrashRate > 0 && !s.calm() && s.rng.Float64() < s.cfg.ClientCrashRate {
			if s.rng.IntN(2) == 0 {
				s.crash(sn, s.downtime(), early)
				return
			}
			sn.crashAfterReady = late
		}
	}
	s.afterStep(sn, before, nil)
}

// respond sends a replica's answer back to the client that asked.
func (s *Sim) respond(sn *simNode, r replica.ResponseOf[any]) {
	info, ok := sn.tickets[r.Ticket]
	if !ok {
		return
	}
	delete(sn.tickets, r.Ticket)
	s.service.answering(s, sn, info.cmd, r.Err)
	s.send(envelope{resp: &clientResponse{client: info.client, seq: info.seq, from: sn.id, res: r.Result, err: r.Err}})
}

// deliverResponse hands an answer to a client.
func (s *Sim) deliverResponse(resp *clientResponse) {
	if s.cutOff(resp.client) {
		return
	}
	s.stats.Delivered++
	c := s.clients[resp.client]
	if c.op == nil || c.seq != resp.seq {
		return // a late answer to an operation that is already over
	}
	var notLeader *replica.NotLeaderError
	switch {
	case resp.err == nil || s.service.isAnswer(resp.err):
		s.finishOp(c, resp)
	case errors.As(resp.err, &notLeader):
		c.leader = notLeader.Leader
		if notLeader.Leader == 0 {
			s.recordClient(c, EvClientRedirect, resp.from, c.op.cmd, "that no leader is known yet")
			c.op.retryAt = min(c.op.retryAt, s.now+3) // ask again soon
			c.op.noLeader = true
			return
		}
		s.recordClient(c, EvClientRedirect, resp.from, c.op.cmd, fmt.Sprintf("to ask n%d", notLeader.Leader))
		s.sendRequest(c, false)
	case errors.Is(resp.err, replica.ErrProposalDropped):
		c.leader = 0
		c.op.retryAt = min(c.op.retryAt, s.now+1)
	default:
		// A correct client and cluster never produce these (a stale request
		// means a client retried something other than its latest request).
		s.violation(Simulator, fmt.Sprintf("client %s got an unexpected error for request #%d: %v", c.label(), resp.seq, resp.err))
		s.giveUp(c)
	}
}

// finishOp records a client's answer in the history.
func (s *Sim) finishOp(c *simClient, resp *clientResponse) {
	op := c.op
	h := &s.history[op.hist]
	h.ret, h.res, h.err = s.stamp(), resp.res, resp.err
	h.note += fmt.Sprintf(", answered at tick %d by n%d", s.now, resp.from)
	s.stats.OpsDone++
	c.leader = resp.from
	c.op = nil
	s.recordClient(c, EvClientDone, resp.from, op.cmd, fmt.Sprintf("%s → %s, after %d ticks", s.service.describe(op.cmd),
		s.service.describeAnswer(op.cmd, resp.res, resp.err), s.now-op.started))
	if c.done != nil {
		c.done(resp)
	}
}

// giveUp ends a client's operation without an answer: it may or may not
// have taken effect.
func (s *Sim) giveUp(c *simClient) {
	op := c.op
	h := &s.history[op.hist]
	h.unknown = true
	h.note += fmt.Sprintf(", given up at tick %d", s.now)
	s.stats.OpsUnknown++
	c.op = nil
	s.recordClient(c, EvClientGaveUp, 0, op.cmd, fmt.Sprintf("%s (request #%d) after %d ticks", s.service.describe(op.cmd), c.seq, s.now-op.started))
	if c.done != nil {
		c.done(nil)
	}
}

// stampsPerTick is the resolution of history timestamps: a call or return
// recorded during tick t is stamped between t*stampsPerTick and
// t*stampsPerTick + stampsPerTick - 1.
const stampsPerTick = 1000

// stamp returns the next history timestamp: the current tick, times
// stampsPerTick, plus the number of calls and returns already recorded in
// this tick. So stamp/stampsPerTick is the simulated tick, and calls and
// returns in the same tick keep the exact order in which they happened.
// (Stamps keep going up even if a tick ever recorded more than
// stampsPerTick of them; they would then run into the next tick's range.)
func (s *Sim) stamp() int64 {
	s.clock = max(s.clock+1, int64(s.now)*stampsPerTick)
	return s.clock
}

// ended returns a copy of a history for checking, in which the operations
// still waiting for an answer are marked unknown.
func ended(history []clientRecord) []clientRecord {
	out := slices.Clone(history)
	for i := range out {
		if out[i].ret == 0 && !out[i].unknown {
			out[i].unknown = true
			out[i].note += ", still waiting when the run ended"
		}
	}
	return out
}

// History returns every client operation on the key-value store so far, in
// the order they were started. Operations still waiting for an answer are
// marked Unknown. (With Config.Controller there are none: see
// ControllerHistory.)
func (s *Sim) History() []checker.Operation {
	if _, ok := s.service.(kvService); !ok {
		return nil
	}
	return kvHistory(ended(s.history))
}

// ControllerHistory is History for a cluster that runs the shard
// controller.
func (s *Sim) ControllerHistory() []checker.ControllerOperation {
	if _, ok := s.service.(*controllerService); !ok {
		return nil
	}
	return controllerHistory(ended(s.history))
}

// CheckLinearizable checks everything the clients saw so far for
// linearizability, giving up after timeout (0 means no limit).
func (s *Sim) CheckLinearizable(timeout time.Duration) checker.Result {
	return s.service.check(ended(s.history), timeout)
}

// ClientsBusy returns how many clients are in the middle of an operation.
func (s *Sim) ClientsBusy() int {
	n := 0
	for _, c := range s.clients {
		if c.op != nil {
			n++
		}
	}
	return n
}
