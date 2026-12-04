package server

import (
	"fmt"
	"time"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
)

// maxBatch is how many already-waiting events the loop handles before it
// processes a Ready, so one fsync covers many proposals and messages.
const maxBatch = 256

// run is the node's loop. It is the only goroutine that touches the Raft
// node. Each turn it handles one event (a tick, a message from another
// node, or a client proposal), then any further events that are already
// waiting, then the resulting Ready.
func (s *Server) run() {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.node.Tick()
		case m := <-s.recvc:
			s.step(m)
		case p := <-s.propc:
			s.propose(p)
		case <-s.stopc:
			s.failWaiters(ErrClosed)
			return
		}
		s.drain()
		if err := s.handleReady(); err != nil {
			s.log.Error("raft node stopped: it is not safe to continue", "err", err)
			s.err = err
			s.failWaiters(fmt.Errorf("server: node stopped: %w", err))
			return
		}
		s.afterReady()
	}
}

// drain handles events that are already waiting, without blocking.
func (s *Server) drain() {
	for range maxBatch {
		select {
		case m := <-s.recvc:
			s.step(m)
		case p := <-s.propc:
			s.propose(p)
		default:
			return
		}
	}
}

func (s *Server) step(m raft.Message) {
	if err := s.node.Step(m); err != nil {
		s.log.Warn("dropped a message that does not belong to this cluster", "err", err)
	}
}

// propose adds a client's command to the log, if this node is the leader,
// and remembers the proposal until its entry is applied.
func (s *Server) propose(p *proposal) {
	st := s.node.Status()
	if st.Role != raft.Leader {
		p.done <- proposalResult{err: s.notLeader(st.Lead)}
		return
	}
	if err := s.node.Propose(p.data); err != nil {
		p.done <- proposalResult{err: fmt.Errorf("server: %w", err)}
		return
	}
	st = s.node.Status()
	p.index, p.term = st.LastIndex, st.Term
	s.waiters[p.index] = p
}

func (s *Server) notLeader(lead uint64) *NotLeaderError {
	return &NotLeaderError{Leader: lead, LeaderURL: s.cfg.ClientURLs[lead]}
}

// handleReady does the work Raft asks for, in the order its safety depends
// on (CLAUDE.md, "Raft rules"):
//
//  1. Save the HardState and new entries, and fsync. A vote or an
//     acknowledgment that is sent must never be forgotten in a crash, so
//     nothing leaves the node before this succeeds.
//  2. Send the messages.
//  3. Apply the committed entries to the key-value store, answering the
//     clients that are waiting for them.
//  4. Tell Raft the work is done.
//
// A failed save is fatal: after a failed fsync the node cannot know what is
// on disk, so it stops rather than risk breaking a promise.
func (s *Server) handleReady() error {
	if !s.node.HasReady() {
		return nil
	}
	rd := s.node.Ready()
	if err := s.persister.Save(rd.HardState, rd.Entries); err != nil {
		return fmt.Errorf("save raft state: %w", err)
	}
	s.sender.Send(rd.Messages)
	for _, e := range rd.CommittedEntries {
		if err := s.apply(e); err != nil {
			return err
		}
	}
	s.node.Advance()
	return nil
}

// apply applies one committed entry and answers the client waiting for it,
// if it was proposed here.
func (s *Server) apply(e raft.Entry) error {
	var res kv.Result
	var applyErr error
	if !e.IsNoop() {
		var cmd kv.Command
		if err := cmd.UnmarshalBinary(e.Data); err != nil {
			// Every node would hit the same entry, so skipping it here would
			// make this replica differ from the others. Stop instead.
			return fmt.Errorf("apply entry %d: %w", e.Index, err)
		}
		// An error here (such as a stale request) is a deterministic
		// outcome of the command, the same on every node: it goes back to
		// the client, it does not stop the node.
		res, applyErr = s.kv.Apply(cmd)
	}

	p, ok := s.waiters[e.Index]
	if !ok {
		return nil
	}
	delete(s.waiters, e.Index)
	if p.term != e.Term {
		// Another leader's entry took this index: ours was overwritten.
		p.done <- proposalResult{err: ErrProposalDropped}
		return nil
	}
	p.done <- proposalResult{res: res, err: applyErr}
	return nil
}

// afterReady publishes the node's status and, if the node lost (or changed)
// its leadership, fails the proposals still waiting: this node can no
// longer be sure what happens to their entries.
func (s *Server) afterReady() {
	st := s.node.Status()
	s.status.Store(&st)
	now := leadership{st.Role, st.Term, st.Lead}
	if now == s.lastLeadership {
		return
	}
	prev := s.lastLeadership
	s.lastLeadership = now
	switch {
	case st.Role == raft.Leader:
		s.log.Info("became leader", "term", st.Term)
	case st.Role == raft.Candidate && prev.role != raft.Candidate:
		// Logged once per run of failed elections, not on every retry, so
		// a node cut off from the majority does not flood the log.
		s.log.Info("heard from no leader in time; starting an election", "term", st.Term)
	case st.Lead != raft.None && st.Lead != prev.lead:
		s.log.Info("following", "leader", fmt.Sprintf("n%d", st.Lead), "term", st.Term)
	}
	for idx, p := range s.waiters {
		if st.Role != raft.Leader || p.term != st.Term {
			delete(s.waiters, idx)
			p.done <- proposalResult{err: ErrProposalDropped}
		}
	}
}

// failWaiters answers every waiting proposal with err.
func (s *Server) failWaiters(err error) {
	for idx, p := range s.waiters {
		delete(s.waiters, idx)
		p.done <- proposalResult{err: err}
	}
}
