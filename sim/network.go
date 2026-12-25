package sim

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/gopal089/quorum/raft"
)

// envelope is a message in flight: a Raft message between nodes, or a
// client's request or a node's answer to it.
type envelope struct {
	sent int    // tick at which the message was sent
	at   int    // tick at which the message arrives
	seq  uint64 // send order
	raft *raft.Message
	req  *clientRequest
	resp *clientResponse
}

// send hands a message to the network, which may drop it or delay it.
func (s *Sim) send(e envelope) {
	s.stats.Sent++
	if !s.calm() && s.cfg.DropRate > 0 && s.rng.Float64() < s.cfg.DropRate {
		s.stats.Dropped++
		return
	}
	s.seq++
	e.sent = s.now
	e.at = s.now + s.cfg.MinDelay + s.rng.IntN(s.cfg.MaxDelay-s.cfg.MinDelay+1)
	e.seq = s.seq
	s.queue = append(s.queue, e)
}

// deliverDue delivers every message whose arrival tick has come, earliest
// first. Random delays mean messages can overtake each other.
func (s *Sim) deliverDue() {
	due, later := s.due[:0], s.queue[:0]
	for _, e := range s.queue {
		if e.at <= s.now {
			due = append(due, e)
		} else {
			later = append(later, e)
		}
	}
	clear(s.queue[len(later):]) // what was delivered may be forgotten
	s.queue, s.due = later, due
	slices.SortFunc(due, func(a, b envelope) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.seq, b.seq))
	})
	for _, e := range due {
		switch {
		case e.raft != nil:
			s.deliverRaft(*e.raft)
		case e.req != nil:
			s.deliverRequest(e.req)
		case e.resp != nil:
			s.deliverResponse(e.resp)
		}
	}
}

func (s *Sim) deliverRaft(m raft.Message) {
	if s.part != nil && s.part.blocked[link{m.From, m.To}] {
		s.stats.Partitioned++
		return
	}
	sn := s.nodes[m.To-1]
	if sn.rep == nil {
		s.stats.LostToCrash++
		return
	}
	s.stats.Delivered++
	if m.Type == raft.MsgVoteResp && m.VoteGranted {
		k := voteKey{m.To, m.Term}
		s.received[k] = append(s.received[k], m.From)
	}
	before := sn.rep.Status()
	if err := sn.rep.Step(m); err != nil {
		s.violation(Simulator, fmt.Sprintf("n%d rejected %v: %v", sn.id, m, err))
		return
	}
	s.afterStep(sn, before, &m)
}

// ---- partitions ----

// link is a one-way connection between two nodes.
type link struct{ from, to uint64 }

// partition is a set of broken links, until a given tick.
type partition struct {
	until   int
	blocked map[link]bool
}

// updatePartition heals the current partition when its time is up (or the
// chaos stops), and may start a new one.
func (s *Sim) updatePartition() {
	if s.part != nil {
		if s.now >= s.part.until || s.calm() {
			s.part = nil
			s.record(Event{Kind: EvHeal})
		}
		return
	}
	n := s.cfg.Nodes
	if s.calm() || n < 2 || s.cfg.PartitionRate == 0 || s.rng.Float64() >= s.cfg.PartitionRate {
		return
	}
	blocked := make(map[link]bool)
	cut := func(a, b uint64) { blocked[link{a, b}], blocked[link{b, a}] = true, true }
	var desc string
	switch kind := s.rng.IntN(3); kind {
	case 0: // two groups
		perm := s.rng.Perm(n)
		size := 1 + s.rng.IntN(max(1, (n-1)/2))
		var small, big []uint64
		for i, p := range perm {
			if i < size {
				small = append(small, uint64(p+1))
			} else {
				big = append(big, uint64(p+1))
			}
		}
		for _, a := range small {
			for _, b := range big {
				cut(a, b)
			}
		}
		slices.Sort(small)
		slices.Sort(big)
		desc = fmt.Sprintf("{%s} | {%s}: the two groups cannot reach each other", idList(small), idList(big))
	case 1: // the leader alone
		id, _, ok := s.Leader()
		role := "the leader"
		if !ok {
			id, role = uint64(1+s.rng.IntN(n)), "a node"
		}
		for other := uint64(1); other <= uint64(n); other++ {
			if other != id {
				cut(id, other)
			}
		}
		desc = fmt.Sprintf("n%d (%s) is cut off from every other node, though clients can still reach it", id, role)
	default: // links failing in one direction
		var lost []string
		for range 1 + s.rng.IntN(n) {
			a := uint64(1 + s.rng.IntN(n))
			b := uint64(1 + s.rng.IntN(n-1))
			if b >= a {
				b++
			}
			if !blocked[link{a, b}] {
				blocked[link{a, b}] = true
				lost = append(lost, fmt.Sprintf("n%d→n%d", a, b))
			}
		}
		desc = fmt.Sprintf("messages %s are lost, but the opposite directions still work", joinAnd(lost))
	}
	d := s.cfg.MinPartition + s.rng.IntN(s.cfg.MaxPartition-s.cfg.MinPartition+1)
	s.part = &partition{until: s.now + d, blocked: blocked}
	s.stats.Partitions++
	s.record(Event{Kind: EvPartition, Detail: fmt.Sprintf("%s (for %d ticks)", desc, d)})
}

// Isolate cuts node id off from every other node for the given number of
// ticks, replacing any partition in effect. Clients can still reach it.
func (s *Sim) Isolate(id uint64, ticks int) {
	blocked := make(map[link]bool)
	for other := uint64(1); other <= uint64(s.cfg.Nodes); other++ {
		if other != id {
			blocked[link{id, other}], blocked[link{other, id}] = true, true
		}
	}
	s.part = &partition{until: s.now + ticks, blocked: blocked}
	s.stats.Partitions++
	s.record(Event{Kind: EvPartition, Detail: fmt.Sprintf("n%d is cut off from every other node (for %d ticks)", id, ticks)})
}

// Partitioned reports whether a network partition is in effect.
func (s *Sim) Partitioned() bool { return s.part != nil }

func idList(ids []uint64) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = fmt.Sprintf("n%d", id)
	}
	return strings.Join(names, ", ")
}
