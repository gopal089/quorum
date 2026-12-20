package server

import (
	"errors"
	"fmt"
	"time"

	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
)

// maxBatch is how many already-waiting events the loop handles before it
// processes a Ready, so one fsync covers many proposals and messages.
const maxBatch = 256

// run is the node's loop. It is the only goroutine that touches the
// replica. Each turn it handles one event (a tick, a message from another
// node, or a client request), then any further events that are already
// waiting, then the resulting Ready.
//
// All the decisions (what goes in the log, in which order things are saved,
// sent and applied, which request gets which answer) are made by the
// replica, the same code the simulator tests. The loop only supplies real
// time, the real disk and the real network.
func (s *Server) run() {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.rep.Tick()
		case m := <-s.recvc:
			s.step(m)
		case p := <-s.propc:
			s.submit(p)
		case <-s.stopc:
			s.answer(s.rep.DropAll(ErrClosed))
			s.failWaiting(ErrClosed)
			return
		}
		s.drain()
		out, err := s.rep.HandleReady(s.persister, s.sender)
		s.answer(out.Responses)
		if !out.Taken.IsEmpty() {
			s.metrics.snapshotsTaken.Add(1)
			s.log.Info("took a snapshot", "index", out.Taken.Index, "bytes", len(out.Taken.Data))
		}
		if !out.Installed.IsEmpty() {
			s.metrics.snapshotsInstalled.Add(1)
			s.log.Info("installed a snapshot from the leader", "index", out.Installed.Index, "bytes", len(out.Installed.Data))
		}
		s.metrics.walBytes.Store(s.storage.WALSize())
		if err != nil {
			s.log.Error("raft node stopped: it is not safe to continue", "err", err)
			s.err = err
			s.failWaiting(fmt.Errorf("server: node stopped: %w", err))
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
			s.submit(p)
		default:
			return
		}
	}
}

func (s *Server) step(m raft.Message) {
	if err := s.rep.Step(m); err != nil {
		s.log.Warn("dropped a message that does not belong to this cluster", "err", err)
	}
}

// submit hands a client request to the replica.
func (s *Server) submit(p *proposal) {
	s.nextTicket++
	t := s.nextTicket
	s.waiting[t] = p
	if resp := s.rep.Submit(t, p.cmd); resp != nil {
		s.answer([]replica.Response{*resp})
	}
}

// answer sends each response to the request it belongs to.
func (s *Server) answer(responses []replica.Response) {
	for _, r := range responses {
		p, ok := s.waiting[r.Ticket]
		if !ok {
			continue
		}
		delete(s.waiting, r.Ticket)
		err := r.Err
		var nl *replica.NotLeaderError
		if errors.As(err, &nl) {
			err = s.notLeader(nl.Leader)
		}
		p.done <- proposalResult{res: r.Result, err: err}
	}
}

func (s *Server) notLeader(lead uint64) *NotLeaderError {
	return &NotLeaderError{Leader: lead, LeaderURL: s.cfg.ClientURLs[lead]}
}

// afterReady publishes the node's status and logs changes of leadership.
func (s *Server) afterReady() {
	st := s.rep.Status()
	s.status.Store(&st)
	now := leadership{st.Role, st.Term, st.Lead}
	if now == s.lastLeadership {
		return
	}
	if st.Term > s.lastLeadership.term && st.Vote == s.cfg.ID {
		// A node votes for itself in a newer term only when it starts an
		// election (a one-node cluster wins it in the same step).
		s.metrics.elections.Add(1)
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
	case st.Role == raft.PreCandidate && prev.role == raft.Follower:
		s.log.Info("heard from no leader in time; asking whether an election could be won (pre-vote)", "term", st.Term)
	case prev.role == raft.Leader && st.Term == prev.term:
		s.log.Warn("stepping down: no word from a majority of the cluster for an election timeout", "term", st.Term)
	case st.Lead != raft.None && st.Lead != prev.lead:
		s.log.Info("following", "leader", fmt.Sprintf("n%d", st.Lead), "term", st.Term)
	}
}

// failWaiting answers every request still waiting with err.
func (s *Server) failWaiting(err error) {
	for t, p := range s.waiting {
		delete(s.waiting, t)
		p.done <- proposalResult{err: err}
	}
}
