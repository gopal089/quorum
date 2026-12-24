//go:build unix

package main

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
)

// procCluster is a cluster of real quorum-server processes on localhost.
type procCluster struct {
	t         *testing.T
	flags     []string // extra flags for every node
	dirs      []string
	httpAddrs []string
	raftAddrs []string
	procs     []*serverProc // nil while a node is down
	peers     string        // the -peers flag
	urls      string        // the -client-urls flag
}

// startCluster starts n nodes, all with the given extra flags, and kills any
// that are left when the test ends.
func startCluster(t *testing.T, n int, flags ...string) *procCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("starts server processes")
	}
	c := &procCluster{t: t, flags: flags, procs: make([]*serverProc, n)}
	// Grab all the ports first, then release them together, so no two nodes
	// get the same one.
	var held []net.Listener
	var peers, urls []string
	root := t.TempDir()
	for id := 1; id <= n; id++ {
		h, r := listenAny(t), listenAny(t)
		held = append(held, h, r)
		c.httpAddrs = append(c.httpAddrs, h.Addr().String())
		c.raftAddrs = append(c.raftAddrs, r.Addr().String())
		c.dirs = append(c.dirs, filepath.Join(root, fmt.Sprintf("n%d", id)))
		peers = append(peers, fmt.Sprintf("%d=%s", id, r.Addr()))
		urls = append(urls, fmt.Sprintf("%d=http://%s", id, h.Addr()))
	}
	for _, l := range held {
		l.Close()
	}
	c.peers, c.urls = strings.Join(peers, ","), strings.Join(urls, ",")
	for id := 1; id <= n; id++ {
		c.start(id)
	}
	return c
}

func listenAny(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (c *procCluster) start(id int) {
	c.t.Helper()
	c.procs[id-1] = startProcess(c.t, append([]string{
		"--id", strconv.Itoa(id), "--data-dir", c.dirs[id-1],
		"--addr", c.httpAddrs[id-1], "--raft-addr", c.raftAddrs[id-1],
		"--peers", c.peers, "--client-urls", c.urls}, c.flags...)...)
}

// kill SIGKILLs node id.
func (c *procCluster) kill(id int) {
	c.t.Helper()
	c.procs[id-1].sigkill(c.t)
	c.procs[id-1] = nil
}

func (c *procCluster) servers() []string {
	out := make([]string, len(c.httpAddrs))
	for i, a := range c.httpAddrs {
		out[i] = "http://" + a
	}
	return out
}

func (c *procCluster) client(timeout time.Duration) *client.Client {
	c.t.Helper()
	cl, err := client.New(client.Options{Servers: c.servers(), Timeout: timeout})
	if err != nil {
		c.t.Fatal(err)
	}
	return cl
}

// leader waits for a leader and returns its ID.
func (c *procCluster) leader() int {
	c.t.Helper()
	cl := c.client(time.Second)
	deadline := time.Now().Add(15 * time.Second)
	for {
		if st, err := cl.Leader(context.Background()); err == nil {
			return int(st.ID)
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("no leader within 15s\n%s", c.logs())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitConverged waits until every running node has committed and applied
// its whole log, and all of them hold the same log and the same data.
func (c *procCluster) waitConverged(within time.Duration) {
	c.t.Helper()
	cl := c.client(time.Second)
	deadline := time.Now().Add(within)
	var last []client.NodeStatus
	for {
		last = cl.Status(context.Background())
		if converged(last, c.procs) {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("nodes did not converge within %v:\n%+v", within, last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func converged(statuses []client.NodeStatus, procs []*serverProc) bool {
	var ref *client.NodeStatus
	for i, st := range statuses {
		if procs[i] == nil {
			continue
		}
		if st.Err != nil || st.Commit != st.LastIndex || st.Applied != st.LastIndex {
			return false
		}
		if ref == nil {
			ref = &statuses[i]
		} else if st.LastIndex != ref.LastIndex || st.StateHash != ref.StateHash {
			return false
		}
	}
	return ref != nil
}

func (c *procCluster) logs() string {
	var b strings.Builder
	for i, p := range c.procs {
		if p != nil {
			fmt.Fprintf(&b, "--- n%d ---\n%s", i+1, tail(p.output.String(), 15))
		}
	}
	return b.String()
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n") + "\n"
}

var bg = context.Background()

func TestClusterReplicatesWrites(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client(15 * time.Second)
	for i := range 50 {
		if err := cl.Put(bg, fmt.Sprintf("key-%02d", i), []byte(fmt.Sprintf("value-%02d", i))); err != nil {
			t.Fatalf("write %d: %v\n%s", i, err, c.logs())
		}
	}
	c.waitConverged(15 * time.Second)
	for _, st := range cl.Status(bg) {
		if st.Keys != 50 {
			t.Fatalf("%s has %d keys, want 50", st.URL, st.Keys)
		}
	}
	for i := range 50 {
		v, found, err := cl.Get(bg, fmt.Sprintf("key-%02d", i))
		if err != nil || !found || string(v) != fmt.Sprintf("value-%02d", i) {
			t.Fatalf("key-%02d = %q, %v, %v", i, v, found, err)
		}
	}
}

// TestKillLeaderDuringWrites SIGKILLs the leader while four clients are
// appending, restarts it, and checks the outcome token by token: every
// acknowledged append is present exactly once, nothing appears twice, and
// each client's appends are in the order it made them.
func TestKillLeaderDuringWrites(t *testing.T) {
	c := startCluster(t, 5)
	const writers = 4
	var (
		acked     [writers][]int // token numbers each writer got an OK for
		attempted [writers]int   // how many appends each writer started
		total     atomic.Int64
		stop      atomic.Bool
		wg        sync.WaitGroup
	)
	for w := range writers {
		cl := c.client(20 * time.Second)
		wg.Go(func() {
			for i := 0; !stop.Load(); i++ {
				attempted[w] = i + 1
				if err := cl.Append(bg, fmt.Sprintf("w%d", w), []byte(fmt.Sprintf("%d;", i))); err != nil {
					t.Errorf("writer %d, append %d: %v", w, i, err)
					return
				}
				acked[w] = append(acked[w], i)
				total.Add(1)
			}
		})
	}

	waitCount := func(n int64) {
		deadline := time.Now().Add(30 * time.Second)
		for total.Load() < n && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitCount(40)
	leader := c.leader()
	c.kill(leader) // mid-stream
	killedAt := total.Load()
	waitCount(killedAt + 80) // the survivors carry on under a new leader
	stop.Store(true)
	wg.Wait()
	if t.Failed() {
		t.Fatalf("writes failed around the kill\n%s", c.logs())
	}
	if newLeader := c.leader(); newLeader == leader {
		t.Fatalf("n%d is still the leader after being killed", leader)
	}

	c.start(leader) // the old leader comes back as a follower
	c.waitConverged(20 * time.Second)

	reader := c.client(15 * time.Second)
	for w := range writers {
		v, _, err := reader.Get(bg, fmt.Sprintf("w%d", w))
		if err != nil {
			t.Fatal(err)
		}
		checkAppends(t, fmt.Sprintf("writer %d", w), string(v), acked[w], attempted[w])
	}
	t.Logf("%d appends acknowledged (%d before the leader n%d was killed); every one present exactly once",
		total.Load(), killedAt, leader)
}

// checkAppends checks the value that one writer made with appends "0;",
// "1;", and so on: every acknowledged one is there, none is there twice, and
// they are in order. attempted is how many it started.
func checkAppends(t *testing.T, who, value string, acked []int, attempted int) {
	t.Helper()
	var got []int
	for _, tok := range strings.Split(strings.TrimSuffix(value, ";"), ";") {
		n, err := strconv.Atoi(tok)
		if err != nil {
			t.Fatalf("%s: bad token %q in %q", who, tok, value)
		}
		got = append(got, n)
	}
	if !slices.IsSorted(got) || len(slices.Compact(slices.Clone(got))) != len(got) {
		t.Fatalf("%s: tokens %v are out of order or repeated: an append was applied twice", who, got)
	}
	for _, n := range acked {
		if !slices.Contains(got, n) {
			t.Fatalf("%s: acknowledged append %d is missing from %v", who, n, got)
		}
	}
	if len(got) > attempted {
		t.Fatalf("%s: %d tokens but only %d appends were attempted", who, len(got), attempted)
	}
}

func TestRestartedNodeCatchesUp(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client(15 * time.Second)
	for i := range 20 {
		if err := cl.Put(bg, fmt.Sprintf("before-%d", i), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	follower := c.leader()%5 + 1
	c.kill(follower)
	for i := range 100 {
		if err := cl.Put(bg, fmt.Sprintf("while-down-%d", i), []byte("y")); err != nil {
			t.Fatal(err)
		}
	}
	c.start(follower)
	c.waitConverged(20 * time.Second)
	st := cl.Status(bg)[follower-1]
	if st.Keys != 120 {
		t.Fatalf("restarted n%d has %d keys, want 120", follower, st.Keys)
	}
}

func TestNoWritesWithoutAMajority(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client(15 * time.Second)
	if err := cl.Put(bg, "first", []byte("1")); err != nil {
		t.Fatal(err)
	}
	leader := c.leader()
	down := []int{leader, leader%5 + 1, (leader+1)%5 + 1} // the leader and two more
	for _, id := range down {
		c.kill(id)
	}

	short := c.client(3 * time.Second)
	if err := short.Put(bg, "second", []byte("2")); err == nil {
		t.Fatal("a write succeeded with only 2 of 5 nodes running")
	}

	c.start(down[1]) // 3 of 5: a majority again
	if err := cl.Put(bg, "third", []byte("3")); err != nil {
		t.Fatalf("write with a majority back: %v\n%s", err, c.logs())
	}
	for key, want := range map[string]string{"first": "1", "third": "3"} {
		if v, _, err := cl.Get(bg, key); err != nil || string(v) != want {
			t.Fatalf("%s = %q, %v; want %q", key, v, err, want)
		}
	}
}
