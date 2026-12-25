package sim

import (
	"fmt"
	"slices"

	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/shard"
)

// leading is what a node of a data group does while it leads its group, on
// top of answering requests: it follows the configurations of the shard
// controller, and hands shards over to other groups. server.Group does the
// same for real. The decisions are made by group.Follower and
// group.Handover, the very code that the server runs. This only passes
// questions, answers and commands along, through a network that loses and
// delays them.
type leading struct {
	group *dataGroup
	node  uint64

	// The rest is empty while the node does not lead: a leader keeps nothing
	// that its successor would need.
	rep     anyReplica // the replica that leads
	view    group.View
	version uint64 // of the state that view describes

	follower     group.Follower
	atController *simClient // speaks for the node at the shard controller
	asking       bool
	asked        shard.Command
	adopt        *group.Command // to be put into the group's log
	next         int            // the tick at which to go on

	lanes   []*lane
	reached map[shard.GroupID]uint64 // the configurations that other groups have said they are at
}

// lane hands over shards to one other group, one after the other. A leader
// has several for each group, so that several shards can move at a time.
type lane struct {
	leading *leading
	to      *dataGroup
	agent   *simClient // speaks for the node at that group

	busy     bool
	id       group.MoveID
	handover *group.Handover
	stopped  bool // the group has stopped serving the shard, the last time anybody looked
	waiting  bool // for the other group's answer
	next     int  // the tick at which to go on, or to try again
}

const (
	// pollEvery is how many ticks a group waits before it asks the shard
	// controller again whether there is a new configuration.
	pollEvery = 10
	// retryEvery is how many ticks a leader waits before it does something
	// again that has not had an effect.
	retryEvery = 20
	// notReadyWait is how many ticks a leader waits before it asks a group
	// again that was not ready for a shard.
	notReadyWait = 6
)

func (s *Sharded) newLeading(g *dataGroup, node uint64) *leading {
	l := &leading{group: g, node: node}
	name := fmt.Sprintf("g%d-n%d", g.id, node)
	l.atController = s.controller.addAgent(name, func(resp *clientResponse) { s.followed(l, resp) })
	l.atController.cut = func() bool { return !s.connected(g.id, shard.NoGroup) }
	for _, to := range s.groups {
		if to == g {
			continue
		}
		for range s.cfg.MovesAtOnce {
			ln := &lane{leading: l, to: to}
			ln.agent = to.sim.addAgent(name, func(resp *clientResponse) { s.received(ln, resp) })
			ln.agent.cut = func() bool { return !s.connected(g.id, to.id) }
			l.lanes = append(l.lanes, ln)
		}
	}
	return l
}

// lead lets a node do what a leader does, if it is one.
func (s *Sharded) lead(l *leading) {
	sn := l.group.sim.nodes[l.node-1]
	if l.rep != nil && (sn.rep != l.rep || !leads(sn)) {
		s.stopLeading(l)
	}
	if !leads(sn) {
		return
	}
	state := sn.rep.(groupReplica).state
	if l.rep == nil || state.Version() != l.version {
		if l.rep == nil {
			l.reached = make(map[shard.GroupID]uint64)
		}
		l.rep, l.view, l.version = sn.rep, state.View(), state.Version()
		l.next = min(l.next, s.now)
	}
	s.follow(l, sn)
	for _, ln := range l.lanes {
		if sn.rep != l.rep {
			return // it crashed while it wrote into its log
		}
		s.handOver(l, ln, sn)
	}
}

// stopLeading forgets everything, and stops waiting for answers.
func (s *Sharded) stopLeading(l *leading) {
	s.controller.cancel(l.atController)
	for _, ln := range l.lanes {
		ln.stop()
	}
	l.rep, l.view, l.version, l.follower = nil, group.View{}, 0, group.Follower{}
	l.asking, l.adopt, l.next, l.reached = false, nil, 0, nil
}

func (ln *lane) stop() {
	ln.to.sim.cancel(ln.agent)
	ln.busy, ln.handover, ln.stopped, ln.waiting, ln.next = false, nil, false, false, 0
}

// follow goes on with following the configurations.
func (s *Sharded) follow(l *leading, sn *simNode) {
	if cmd := l.adopt; cmd != nil {
		l.adopt, l.next = nil, s.now+retryEvery
		l.group.sim.submit(sn, *cmd, nil)
		return
	}
	if l.asking || s.now < l.next {
		return
	}
	if ask, ok := l.follower.Next(l.group.id, l.view); ok {
		l.asking, l.asked = true, ask
		s.controller.ask(l.atController, l.atController.seq+1, ask)
	}
}

// followed takes the shard controller's answer to a leader.
func (s *Sharded) followed(l *leading, resp *clientResponse) {
	l.asking, l.next = false, s.now+pollEvery
	if resp == nil || resp.err != nil { // no answer, or no such configuration yet
		return
	}
	cmd, more := l.follower.Heard(l.group.id, l.asked, resp.res.(shard.Result))
	l.adopt = cmd // for the next call of follow, if the node still leads
	if more {
		l.next = s.now
	}
}

// handOver goes on with handing over a shard, or starts with another one.
func (s *Sharded) handOver(l *leading, ln *lane, sn *simNode) {
	m, ok := l.move(ln.id)
	if ln.busy && !ok {
		ln.stop() // the shard has moved
	}
	if !ln.busy {
		if m, ok = l.nextMove(ln.to.id); !ok {
			return
		}
		ln.busy, ln.id, ln.handover, ln.stopped = true, m.MoveID, &group.Handover{Reached: l.reached[m.To]}, m.Stopped
	}
	if m.Stopped != ln.stopped {
		ln.stopped, ln.next = m.Stopped, s.now // this step is done, so there is no need to wait
	}
	if ln.waiting || s.now < ln.next {
		return
	}
	ln.next = s.now + retryEvery
	send, propose := ln.handover.Next(m, s.cfg.PieceSize)
	if send != nil {
		ln.waiting = true
		ln.to.sim.ask(ln.agent, ln.agent.seq+1, group.Command{Piece: send})
	}
	if propose != nil {
		l.group.sim.submit(sn, *propose, nil)
	}
}

// received takes another group's answer to a piece of a shard.
func (s *Sharded) received(ln *lane, resp *clientResponse) {
	ln.waiting, ln.next = false, s.now
	if resp == nil || resp.err != nil {
		return
	}
	r := resp.res.(group.Result).Receipt
	ln.leading.reached[ln.to.id] = max(ln.leading.reached[ln.to.id], r.Config)
	ln.handover.Heard(r)
	if !ln.handover.Ready(group.Move{MoveID: ln.id}) {
		ln.next = s.now + notReadyWait
	}
}

// move returns the move with the given ID, if the group still has to make it.
func (l *leading) move(id group.MoveID) (group.Move, bool) {
	for _, m := range l.view.Moves {
		if m.MoveID == id {
			return m, true
		}
	}
	return group.Move{}, false
}

// nextMove returns the first move to the given group that no lane works on.
func (l *leading) nextMove(to shard.GroupID) (group.Move, bool) {
	for _, m := range l.view.Moves {
		if m.To == to && !slices.ContainsFunc(l.lanes, func(ln *lane) bool { return ln.busy && ln.id == m.MoveID }) {
			return m, true
		}
	}
	return group.Move{}, false
}
