package sim

import (
	"errors"
	"fmt"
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
	idx    int    // 0-based; shown as c1, c2, ...; its client ID is idx+1
	seq    uint64 // sequence number of its latest request
	leader uint64 // the node it believes leads, or 0
	next   int    // round-robin position when it does not know the leader
	op     *clientOp
	manual bool // it only runs the operations given to StartOp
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
	s.beginOp(c, s.service.pick(s.rng, uint64(c.idx+1), c.seq+1))
}

// beginOp writes down cmd, the client's next request, and sends it.
func (s *Sim) beginOp(c *simClient, cmd any) {
	c.seq++
	s.opsStarted++
	s.stats.Ops++
	s.history = append(s.history, clientRecord{client: c.idx, cmd: cmd, call: s.stamp(),
		note: fmt.Sprintf("c%d request #%d, sent at tick %d", c.idx+1, c.seq, s.now)})
	c.op = &clientOp{cmd: cmd, hist: len(s.history) - 1, started: s.now, giveUpAt: s.now + s.cfg.GiveUpAfter}
	s.sendRequest(c, false)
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
		s.record(Event{Kind: EvClientRetry, Client: c.idx + 1, Node: target,
			Detail: fmt.Sprintf("%s and sends it again, to n%d", why, target)})
	} else {
		s.record(Event{Kind: EvClientStart, Client: c.idx + 1, Node: target,
			Detail: fmt.Sprintf("%s (request #%d)", s.service.describe(op.cmd), c.seq)})
	}
	s.send(envelope{req: &clientRequest{client: c.idx, seq: c.seq, cmd: op.cmd, to: target}})
}

// deliverRequest hands a client request to a node's replica.
func (s *Sim) deliverRequest(req *clientRequest) {
	sn := s.nodes[req.to-1]
	if sn.rep == nil {
		s.stats.LostToCrash++
		return
	}
	s.stats.Delivered++
	s.nextTicket++
	t := s.nextTicket
	sn.tickets[t] = ticketInfo{client: req.client, seq: req.seq}
	before := sn.rep.Status()
	if resp := sn.rep.Submit(t, req.cmd); resp != nil {
		s.respond(sn, *resp)
	} else {
		st := sn.rep.Status()
		ev := Event{Kind: EvPropose, Node: sn.id, Term: st.Term, First: st.LastIndex, Last: st.LastIndex,
			Detail: fmt.Sprintf("c%d's %s", req.client+1, s.service.describe(req.cmd))}
		// A crash in the middle of a client's request: before the new entry
		// is saved, or after it is saved and sent but before it commits.
		early, late := " right after taking a client's request into its log, before saving it",
			" right after saving and sending a client's new entry, before it could commit"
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
	s.send(envelope{resp: &clientResponse{client: info.client, seq: info.seq, from: sn.id, res: r.Result, err: r.Err}})
}

// deliverResponse hands an answer to a client.
func (s *Sim) deliverResponse(resp *clientResponse) {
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
			s.record(Event{Kind: EvClientRedirect, Client: c.idx + 1, Node: resp.from,
				Detail: "that no leader is known yet"})
			c.op.retryAt = min(c.op.retryAt, s.now+3) // ask again soon
			c.op.noLeader = true
			return
		}
		s.record(Event{Kind: EvClientRedirect, Client: c.idx + 1, Node: resp.from,
			Detail: fmt.Sprintf("to ask n%d", notLeader.Leader)})
		s.sendRequest(c, false)
	case errors.Is(resp.err, replica.ErrProposalDropped):
		c.leader = 0
		c.op.retryAt = min(c.op.retryAt, s.now+1)
	default:
		// A correct client and cluster never produce these (a stale request
		// means a client retried something other than its latest request).
		s.violation(Simulator, fmt.Sprintf("client c%d got an unexpected error for request #%d: %v", c.idx+1, resp.seq, resp.err))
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
	s.record(Event{Kind: EvClientDone, Client: c.idx + 1, Node: resp.from,
		Detail: fmt.Sprintf("%s → %s, after %d ticks", s.service.describe(op.cmd),
			s.service.describeAnswer(op.cmd, resp.res, resp.err), s.now-op.started)})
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
	s.record(Event{Kind: EvClientGaveUp, Client: c.idx + 1,
		Detail: fmt.Sprintf("%s (request #%d) after %d ticks", s.service.describe(op.cmd), c.seq, s.now-op.started)})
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

// records returns every client operation so far, in the order they were
// started. Operations still waiting for an answer are marked unknown.
func (s *Sim) records() []clientRecord {
	out := make([]clientRecord, len(s.history))
	copy(out, s.history)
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
	return kvHistory(s.records())
}

// ControllerHistory is History for a cluster that runs the shard
// controller.
func (s *Sim) ControllerHistory() []checker.ControllerOperation {
	if _, ok := s.service.(*controllerService); !ok {
		return nil
	}
	return controllerHistory(s.records())
}

// CheckLinearizable checks everything the clients saw so far for
// linearizability, giving up after timeout (0 means no limit).
func (s *Sim) CheckLinearizable(timeout time.Duration) checker.Result {
	return s.service.check(s.records(), timeout)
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
