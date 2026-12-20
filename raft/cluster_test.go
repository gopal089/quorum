package raft

import (
	"fmt"
	"slices"
	"testing"
)

// cluster is a hand-driven network for tests. Nothing happens unless the
// test makes it happen: nodes tick only when told, and each delivery round
// decides exactly which messages get through. It handles every Ready the
// way a real server must: save, then send, then apply, then Advance.
type cluster struct {
	t          *testing.T
	ids        []uint64
	maxEntries int
	nodes      map[uint64]*Node // nil while crashed
	disks      map[uint64]*testDisk
	applied    map[uint64][]Entry     // what each node's state machine applied (lost on crash)
	snapshots  map[uint64]Snapshot    // the snapshot each node's state machine started from
	reads      map[uint64][]ReadState // ReadIndex requests each node made ready
	queue      []Message
	// preVote and checkQuorum switch those features on for nodes booted
	// from now on.
	preVote, checkQuorum bool
}

type testDisk struct {
	snap    Snapshot
	hs      HardState
	entries []Entry // the entries after snap
}

// save writes entries to the disk; an entry at index i replaces whatever
// was saved at i and after.
func (d *testDisk) save(entries []Entry) {
	for _, e := range entries {
		d.entries = append(d.entries[:e.Index-d.snap.Index-1], e)
	}
}

// saveSnapshot writes snap and drops the entries it covers, keeping the
// ones after it if the log has snap's last entry (Figure 13, rules 6-7).
func (d *testDisk) saveSnapshot(snap Snapshot) {
	var kept []Entry
	for i, e := range d.entries {
		if e.Index == snap.Index && e.Term == snap.Term {
			kept = slices.Clone(d.entries[i+1:])
		}
	}
	d.snap, d.entries = snap, kept
}

func newCluster(t *testing.T, size, maxEntries int) *cluster {
	t.Helper()
	c := &cluster{
		t:          t,
		maxEntries: maxEntries,
		nodes:      make(map[uint64]*Node),
		disks:      make(map[uint64]*testDisk),
		applied:    make(map[uint64][]Entry),
		snapshots:  make(map[uint64]Snapshot),
		reads:      make(map[uint64][]ReadState),
	}
	for id := uint64(1); id <= uint64(size); id++ {
		c.ids = append(c.ids, id)
		c.disks[id] = &testDisk{}
	}
	for _, id := range c.ids {
		c.boot(id)
	}
	return c
}

// boot starts node id from what is on its disk.
func (c *cluster) boot(id uint64) {
	c.t.Helper()
	d := c.disks[id]
	n, err := NewNode(Config{
		ID: id, Peers: c.ids, ElectionTick: 10, HeartbeatTick: 1,
		MaxEntriesPerMsg: c.maxEntries, Rand: fixedRand{0}, PreVote: c.preVote, CheckQuorum: c.checkQuorum,
		Snapshot: d.snap, HardState: d.hs, Entries: slices.Clone(d.entries),
	})
	if err != nil {
		c.t.Fatalf("boot n%d: %v", id, err)
	}
	c.nodes[id] = n
	c.applied[id] = nil // the state machine is rebuilt from the snapshot by re-applying
	c.snapshots[id] = d.snap
}

// crash stops node id; only its disk survives.
func (c *cluster) crash(id uint64) { c.nodes[id] = nil }

// process handles node id's Ready, if it has one.
func (c *cluster) process(id uint64) {
	n := c.nodes[id]
	if n == nil || !n.HasReady() {
		return
	}
	rd := n.Ready()
	d := c.disks[id]
	if !rd.Snapshot.IsEmpty() {
		d.saveSnapshot(rd.Snapshot)
	}
	if !rd.HardState.IsEmpty() {
		d.hs = rd.HardState
	}
	d.save(rd.Entries)
	c.queue = append(c.queue, rd.Messages...)
	if !rd.Snapshot.IsEmpty() {
		c.applied[id], c.snapshots[id] = nil, rd.Snapshot // the state machine restarts from the snapshot
	}
	c.applied[id] = append(c.applied[id], rd.CommittedEntries...)
	c.reads[id] = append(c.reads[id], rd.ReadStates...)
	n.Advance()
}

// deliver runs delivery rounds until the network is quiet. Messages that
// allow rejects, or that are addressed to a crashed node, are lost.
func (c *cluster) deliver(allow func(Message) bool) {
	c.t.Helper()
	for range 1000 {
		for _, id := range c.ids {
			c.process(id)
		}
		if len(c.queue) == 0 {
			return
		}
		batch := c.queue
		c.queue = nil
		for _, m := range batch {
			n := c.nodes[m.To]
			if n == nil || !allow(m) {
				continue
			}
			if err := n.Step(m); err != nil {
				c.t.Fatalf("Step(%v): %v", m, err)
			}
			c.process(m.To)
		}
	}
	c.t.Fatal("network never went quiet")
}

// tick ticks node id once and delivers the result under allow.
func (c *cluster) tick(id uint64, allow func(Message) bool) {
	c.nodes[id].Tick()
	c.deliver(allow)
}

// elect makes node id start elections until it wins, delivering only
// messages that allow lets through. Each attempt ticks the node until its
// election timer fires.
func (c *cluster) elect(id uint64, allow func(Message) bool) {
	c.t.Helper()
	n := c.nodes[id]
	for range 5 {
		start := n.Status().Term
		for n.Status().Term == start {
			n.Tick()
		}
		c.deliver(allow)
		if n.Status().Role == Leader {
			return
		}
	}
	c.t.Fatalf("n%d did not win an election: %+v", id, n.Status())
}

// propose proposes data on leader id.
func (c *cluster) propose(id uint64, data string) {
	c.t.Helper()
	if err := c.nodes[id].Propose([]byte(data)); err != nil {
		c.t.Fatalf("n%d.Propose: %v", id, err)
	}
}

// compact takes a snapshot on node id at its applied index, as a server
// would, and saves it.
func (c *cluster) compact(id uint64) Snapshot {
	c.t.Helper()
	n := c.nodes[id]
	applied := n.Status().Applied
	snap, err := n.Compact(applied, []byte(fmt.Sprintf("state of n%d at %d", id, applied)))
	if err != nil {
		c.t.Fatalf("n%d.Compact(%d): %v", id, applied, err)
	}
	c.disks[id].saveSnapshot(snap)
	return snap
}

// logTerms returns the terms of node id's saved log, entry by entry.
func (c *cluster) logTerms(id uint64) []uint64 {
	var out []uint64
	for _, e := range c.disks[id].entries {
		out = append(out, e.Term)
	}
	return out
}

// among lets through only messages between the listed nodes.
func among(ids ...uint64) func(Message) bool {
	return func(m Message) bool {
		return slices.Contains(ids, m.From) && slices.Contains(ids, m.To)
	}
}

// all lets every message through.
func all(Message) bool { return true }
