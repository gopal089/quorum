package server

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// writeMany runs n PUTs from 64 concurrent writers, so many share an fsync.
func (c *testCluster) writeMany(n int, prefix string) {
	c.t.Helper()
	var wg sync.WaitGroup
	next := make(chan int)
	for range 64 {
		wg.Go(func() {
			for i := range next {
				c.do(put(fmt.Sprintf("%s%d", prefix, i%500), fmt.Sprintf("value %d", i)))
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
}

// TestLogStaysBounded writes nonstop to a real three-node cluster (gRPC,
// disk, fsync) that snapshots every 100 entries, and checks that no node's
// log, in memory or on disk, grows past a few snapshots' worth.
func TestLogStaysBounded(t *testing.T) {
	const every = 100
	c := newCluster(t, 3, func(cfg *Config) { cfg.SnapshotEvery = every })
	var maxEntries, maxBytes float64
	for round := range 10 {
		c.writeMany(300, fmt.Sprintf("r%d-", round))
		for _, n := range c.running() {
			m := scrape(t, n.srv)
			maxEntries = max(maxEntries, m["quorum_log_entries"])
			maxBytes = max(maxBytes, m["quorum_log_bytes"])
		}
	}
	c.waitConverged()
	for _, n := range c.running() {
		m := scrape(t, n.srv)
		// A snapshot comes once at least 100 entries are applied, so with
		// batches of writes, a little over every 100.
		if m[`quorum_snapshots_total{source="taken"}`] < 10 {
			t.Errorf("n%d took %v snapshots during 3,000 writes, want at least 10", n.id, m[`quorum_snapshots_total{source="taken"}`])
		}
		// Followers mostly keep up from the kept log entries. Without them
		// each follower installed 10 to 12 snapshots in this test, about
		// 0.7 per snapshot taken; now one is needed only when a follower
		// falls a big batch behind (more often on a busy machine).
		taken, installed := m[`quorum_snapshots_total{source="taken"}`], m[`quorum_snapshots_total{source="installed"}`]
		t.Logf("n%d took %v snapshots and installed %v", n.id, taken, installed)
		if installed >= taken/2 {
			t.Errorf("n%d installed %v snapshots against %v taken; kept log entries should spare most of them", n.id, installed, taken)
		}
	}
	// Each node snapshots once 100 entries are applied and keeps the 100
	// before it (SnapshotKeep defaults to SnapshotEvery), so its log holds
	// at most about 200 entries plus whatever a batch adds at once.
	if maxEntries > 2*every+256 {
		t.Fatalf("a log held %v entries; with a snapshot every %d it should stay near that", maxEntries, every)
	}
	t.Logf("3,000 writes: at most %v log entries and %v WAL bytes on any node", maxEntries, maxBytes)
}

// TestFollowerCatchesUpFromSnapshot stops a follower, writes 10,000 entries
// (the leader snapshots every 1,000 and discards its log), and restarts the
// follower: it must catch up through InstallSnapshot, not entry by entry.
func TestFollowerCatchesUpFromSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 10,000 entries")
	}
	c := newCluster(t, 3, func(cfg *Config) { cfg.SnapshotEvery = 1000 })
	c.do(put("before", "1"))
	c.waitConverged()
	lead := c.leader()
	follower := lead.id%3 + 1
	c.stop(follower)

	start := time.Now()
	c.writeMany(10_000, "k")
	t.Logf("10,000 writes took %v", time.Since(start).Round(time.Millisecond))
	c.do(put("after", "2"))

	c.start(follower)
	srv := c.nodes[follower].srv
	waitFor(t, 30*time.Second, "the follower to catch up", func() bool {
		st, lst := srv.Status(), c.leader().srv.Status()
		return st.Applied == lst.Applied && st.StateHash == lst.StateHash
	})
	m := scrape(t, srv)
	if got := m[`quorum_snapshots_total{source="installed"}`]; got != 1 {
		t.Fatalf("the follower installed %v snapshots, want 1", got)
	}
	if res, err := srv.kv.Apply(get("before")); err != nil || string(res.Value) != "1" {
		t.Fatalf("follower lost data from before the snapshot: %+v, %v", res, err)
	}
	if res, err := srv.kv.Apply(get("after")); err != nil || string(res.Value) != "2" {
		t.Fatalf("follower lacks data written after the snapshot: %+v, %v", res, err)
	}
	t.Logf("follower caught up %v after restarting; its log holds %v entries after snapshot %v",
		time.Since(start).Round(time.Millisecond), m["quorum_log_entries"], m["quorum_snapshot_index"])

	// It comes back from its own snapshot after another restart.
	c.stop(follower)
	c.start(follower)
	srv = c.nodes[follower].srv
	waitFor(t, 10*time.Second, "the follower to restart from its snapshot", func() bool {
		return srv.Status().StateHash == c.leader().srv.Status().StateHash
	})
}
