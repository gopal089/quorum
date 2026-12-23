package sim

import (
	"errors"
	"fmt"
	"slices"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
)

// This file lets a person take the simulator's controls, as the browser
// demo does: split and heal the network, send a client operation, and watch
// the messages in flight. None of it draws from the run's random generator
// unless it is used, so runs that do not use it are unchanged.

// ErrClientBusy is returned by StartOp while the client still waits for the
// answer to its previous operation.
var ErrClientBusy = errors.New("sim: the client is still waiting for its previous operation")

// Split cuts the network in two until Heal is called, replacing any
// partition in effect: the nodes in group can reach each other but none of
// the other nodes. Clients can still reach every node.
func (s *Sim) Split(group []uint64) error {
	var in, out []uint64
	for id := uint64(1); id <= uint64(s.cfg.Nodes); id++ {
		if slices.Contains(group, id) {
			in = append(in, id)
		} else {
			out = append(out, id)
		}
	}
	if len(in) == 0 || len(out) == 0 {
		return fmt.Errorf("sim: splitting off %v does not divide %d nodes in two groups", group, s.cfg.Nodes)
	}
	blocked := make(map[link]bool)
	for _, a := range in {
		for _, b := range out {
			blocked[link{a, b}], blocked[link{b, a}] = true, true
		}
	}
	s.part = &partition{until: forever, blocked: blocked}
	s.stats.Partitions++
	s.record(Event{Kind: EvPartition,
		Detail: fmt.Sprintf("{%s} | {%s}: the two groups cannot reach each other", idList(in), idList(out))})
	return nil
}

// Heal ends the current partition, if any.
func (s *Sim) Heal() {
	if s.part != nil {
		s.part = nil
		s.record(Event{Kind: EvHeal})
	}
}

// AddClient adds a client that does nothing on its own: it only runs the
// operations given to StartOp. Like every other client, it resends and
// follows redirects until it gets an answer. It returns the client's
// number, from 1.
func (s *Sim) AddClient() int {
	c := &simClient{idx: len(s.clients), next: len(s.clients), manual: true}
	s.clients = append(s.clients, c)
	return c.idx + 1
}

// StartOp makes a client added with AddClient send one operation. value is
// what a Put or Append writes; it must be empty for a Get or Delete.
func (s *Sim) StartOp(client int, kind checker.Kind, key, value string) error {
	if client < 1 || client > len(s.clients) || !s.clients[client-1].manual {
		return fmt.Errorf("sim: client %d was not added with AddClient", client)
	}
	if _, ok := s.service.(kvService); !ok {
		return errors.New("sim: StartOp is for the key-value store, which this cluster does not run")
	}
	c := s.clients[client-1]
	if c.op != nil {
		return ErrClientBusy
	}
	cmd := kv.Command{Key: key, ClientID: uint64(client), Seq: c.seq + 1}
	switch kind {
	case checker.Put:
		cmd.Op = kv.OpPut
	case checker.Append:
		cmd.Op = kv.OpAppend
	case checker.Get:
		cmd.Op = kv.OpGet
	case checker.Delete:
		cmd.Op = kv.OpDelete
	default:
		return fmt.Errorf("sim: unknown operation %v", kind)
	}
	if value != "" {
		cmd.Value = []byte(value)
	}
	if err := cmd.Validate(); err != nil {
		return fmt.Errorf("sim: %w", err)
	}
	s.beginOp(c, cmd)
	return nil
}

// Flight is a message travelling through the simulated network.
type Flight struct {
	Seq        uint64 // unique, in send order
	Sent, At   int    // the ticks at which it was sent and will arrive
	From, To   uint64 // node IDs; 0 stands for the client
	Client     int    // client messages: the client, from 1
	Raft       raft.Message
	IsRaft     bool // Raft is set: a message between nodes
	IsResponse bool // a client message that is a node's answer
}

// InFlight returns the messages now travelling through the network, in the
// order they were sent. A message between two sides of a partition is
// listed too: it is lost only when it arrives.
func (s *Sim) InFlight() []Flight {
	out := make([]Flight, 0, len(s.queue))
	for _, e := range s.queue {
		f := Flight{Seq: e.seq, Sent: e.sent, At: e.at}
		switch {
		case e.raft != nil:
			f.From, f.To, f.Raft, f.IsRaft = e.raft.From, e.raft.To, *e.raft, true
		case e.req != nil:
			f.To, f.Client = e.req.to, e.req.client+1
		case e.resp != nil:
			f.From, f.Client, f.IsResponse = e.resp.from, e.resp.client+1, true
		}
		out = append(out, f)
	}
	return out
}

// Reachable reports whether messages from one node to another get through
// the current partition, if any.
func (s *Sim) Reachable(from, to uint64) bool {
	return s.part == nil || !s.part.blocked[link{from, to}]
}

// HardState returns the term, vote and commit index node id has saved to
// its disk. It survives crashes.
func (s *Sim) HardState(id uint64) raft.HardState { return s.nodes[id-1].disk.hardState }

// EventsSince returns the events recorded after the first n.
func (s *Sim) EventsSince(n int) []Event {
	return slices.Clone(s.events[min(max(n, 0), len(s.events)):])
}
