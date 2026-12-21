package sim

import (
	"errors"
	"fmt"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/replica"
)

// simClient is a simulated client. Like the real client library, it runs
// one operation at a time, sends it to the node it believes is the leader,
// follows redirects, resends the same request (same client ID and sequence
// number) when it hears nothing, and eventually gives up, leaving the
// outcome unknown.
type simClient struct {
	idx    int    // 0-based; shown as c1, c2, ...; its kv client ID is idx+1
	seq    uint64 // sequence number of its latest request
	leader uint64 // the node it believes leads, or 0
	next   int    // round-robin position when it does not know the leader
	op     *clientOp
	manual bool // it only runs the operations given to StartOp
}

// clientOp is the operation a client is working on.
type clientOp struct {
	cmd      kv.Command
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
	cmd    kv.Command
	to     uint64
}

type clientResponse struct {
	client int
	seq    uint64
	from   uint64
	res    kv.Result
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

// startOp picks a random operation on a random key and sends it.
func (s *Sim) startOp(c *simClient) {
	roll := s.rng.IntN(10)
	key := fmt.Sprintf("k%d", s.rng.IntN(s.cfg.Keys))
	cmd := kv.Command{Key: key, ClientID: uint64(c.idx + 1), Seq: c.seq + 1}
	// Every written value is unique, so the checker can tell writes apart.
	token := []byte(fmt.Sprintf("%d.%d;", c.idx+1, cmd.Seq))
	var kind checker.Kind
	switch {
	case roll < 3:
		cmd.Op, cmd.Value, kind = kv.OpPut, token, checker.Put
	case roll < 6:
		cmd.Op, cmd.Value, kind = kv.OpAppend, token, checker.Append
	case roll < 9:
		cmd.Op, kind = kv.OpGet, checker.Get
	default:
		cmd.Op, kind = kv.OpDelete, checker.Delete
	}
	s.beginOp(c, cmd, kind)
}

// beginOp records cmd, the client's next request, in the history and sends
// it.
func (s *Sim) beginOp(c *simClient, cmd kv.Command, kind checker.Kind) {
	c.seq = cmd.Seq
	s.opsStarted++
	s.stats.Ops++
	s.history = append(s.history, checker.Operation{
		Client: c.idx, Kind: kind, Key: cmd.Key, Value: string(cmd.Value), Call: s.stamp(),
		Note: fmt.Sprintf("c%d request #%d, sent at tick %d", c.idx+1, c.seq, s.now),
	})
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
	why := fmt.Sprintf("heard nothing about request #%d for %d ticks", op.cmd.Seq, s.now-op.sentAt)
	if op.noLeader {
		why = fmt.Sprintf("was told no leader is known yet, so after a short wait it asks about request #%d", op.cmd.Seq)
	}
	op.target, op.sentAt, op.noLeader = target, s.now, false
	op.retryAt = s.now + s.cfg.RequestTimeout
	if retry {
		s.record(Event{Kind: EvClientRetry, Client: c.idx + 1, Node: target,
			Detail: fmt.Sprintf("%s and sends it again, to n%d", why, target)})
	} else {
		s.record(Event{Kind: EvClientStart, Client: c.idx + 1, Node: target,
			Detail: fmt.Sprintf("%s (request #%d)", describeCommand(op.cmd), op.cmd.Seq)})
	}
	s.send(envelope{req: &clientRequest{client: c.idx, seq: op.cmd.Seq, cmd: op.cmd, to: target}})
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
		s.record(Event{Kind: EvPropose, Node: sn.id, Term: st.Term, First: st.LastIndex, Last: st.LastIndex,
			Detail: fmt.Sprintf("c%d's %s", req.client+1, describeCommand(req.cmd))})
		// A crash in the middle of a client's request: before the new entry
		// is saved, or after it is saved and sent but before it commits.
		if s.cfg.ClientCrashRate > 0 && !s.calm() && s.rng.Float64() < s.cfg.ClientCrashRate {
			if s.rng.IntN(2) == 0 {
				s.crash(sn, s.downtime(), " right after taking a client's request into its log, before saving it")
				return
			}
			sn.crashAfterReady = true
		}
	}
	s.afterStep(sn, before, nil)
}

// respond sends a replica's answer back to the client that asked.
func (s *Sim) respond(sn *simNode, r replica.Response) {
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
	if c.op == nil || c.op.cmd.Seq != resp.seq {
		return // a late answer to an operation that is already over
	}
	var notLeader *replica.NotLeaderError
	switch {
	case resp.err == nil:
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
	h.Return = s.stamp()
	h.Found = resp.res.Found
	if op.cmd.Op == kv.OpGet {
		h.Output = string(resp.res.Value)
	}
	h.Note += fmt.Sprintf(", answered at tick %d by n%d", s.now, resp.from)
	s.stats.OpsDone++
	c.leader = resp.from
	c.op = nil

	answer := "ok"
	switch {
	case op.cmd.Op == kv.OpGet && resp.res.Found:
		answer = fmt.Sprintf("%q", resp.res.Value)
	case op.cmd.Op == kv.OpGet:
		answer = "missing"
	}
	s.record(Event{Kind: EvClientDone, Client: c.idx + 1, Node: resp.from,
		Detail: fmt.Sprintf("%s → %s, after %d ticks", describeCommand(op.cmd), answer, s.now-op.started)})
}

// giveUp ends a client's operation without an answer: it may or may not
// have taken effect.
func (s *Sim) giveUp(c *simClient) {
	op := c.op
	h := &s.history[op.hist]
	h.Unknown = true
	h.Note += fmt.Sprintf(", given up at tick %d", s.now)
	s.stats.OpsUnknown++
	c.op = nil
	s.record(Event{Kind: EvClientGaveUp, Client: c.idx + 1,
		Detail: fmt.Sprintf("%s (request #%d) after %d ticks", describeCommand(op.cmd), op.cmd.Seq, s.now-op.started)})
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

// History returns every client operation so far, in the order they were
// started. Operations still waiting for an answer are marked Unknown.
func (s *Sim) History() []checker.Operation {
	out := make([]checker.Operation, len(s.history))
	copy(out, s.history)
	for i := range out {
		if out[i].Return == 0 && !out[i].Unknown {
			out[i].Unknown = true
			out[i].Note += ", still waiting when the run ended"
		}
	}
	return out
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
