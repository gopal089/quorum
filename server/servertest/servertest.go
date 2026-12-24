// Package servertest starts real Quorum clusters inside a test process, for
// testing code that talks to a cluster, such as the client library and the
// CLI. Each node is a real server.Server (or, in a sharded Quorum, a
// server.Controller or server.Group) with its own Raft log on disk, talking
// gRPC to the others and HTTP to clients on localhost.
package servertest

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/gopal089/quorum/server"
)

// Node is a running node of any kind: a *server.Server, *server.Controller
// or *server.Group.
type Node interface {
	Handler() http.Handler
	Status() server.NodeStatus
	Done() <-chan struct{}
	Err() error
	Close() error
}

// Cluster is a running test cluster.
type Cluster struct {
	t     testing.TB
	open  func(server.Config) (Node, error)
	nodes []*node // nodes[i] has ID i+1
	peers map[uint64]string
	urls  map[uint64]string
}

type node struct {
	id                 uint64
	dir                string
	raftAddr, httpAddr string
	srv                Node
	httpSrv            *http.Server
}

// Start starts an n-node cluster and stops it when the test ends. Raft
// ticks are 5 ms, so elections take tens of milliseconds.
func Start(t testing.TB, n int) *Cluster {
	t.Helper()
	return start(t, n, func(cfg server.Config) (Node, error) { return server.Open(cfg) })
}

// StartController is Start for a shard controller.
func StartController(t testing.TB, n int) *Cluster {
	t.Helper()
	return start(t, n, func(cfg server.Config) (Node, error) { return server.OpenController(cfg) })
}

func start(t testing.TB, n int, open func(server.Config) (Node, error)) *Cluster {
	t.Helper()
	c := &Cluster{t: t, open: open, peers: make(map[uint64]string), urls: make(map[uint64]string)}
	root := t.TempDir()
	for id := uint64(1); id <= uint64(n); id++ {
		nd := &node{id: id, dir: filepath.Join(root, fmt.Sprintf("n%d", id)), raftAddr: freeAddr(t), httpAddr: freeAddr(t)}
		c.nodes = append(c.nodes, nd)
		c.peers[id] = nd.raftAddr
		c.urls[id] = "http://" + nd.httpAddr
	}
	for id := uint64(1); id <= uint64(n); id++ {
		c.StartNode(id)
	}
	t.Cleanup(func() {
		for id := uint64(1); id <= uint64(n); id++ {
			c.StopNode(id)
		}
	})
	return c
}

func freeAddr(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// URLs returns every node's client URL, in ID order.
func (c *Cluster) URLs() []string {
	out := make([]string, len(c.nodes))
	for i := range c.nodes {
		out[i] = c.urls[uint64(i+1)]
	}
	return out
}

// URL returns node id's client URL.
func (c *Cluster) URL(id uint64) string { return c.urls[id] }

// Node returns node id, or nil while it is stopped.
func (c *Cluster) Node(id uint64) Node { return c.nodes[id-1].srv }

// Dir returns node id's data directory.
func (c *Cluster) Dir(id uint64) string { return c.nodes[id-1].dir }

// StartNode starts (or restarts) node id from its data directory.
func (c *Cluster) StartNode(id uint64) {
	c.t.Helper()
	nd := c.nodes[id-1]
	if nd.srv != nil {
		return
	}
	cfg := server.Config{ID: id, DataDir: nd.dir, ClientURLs: c.urls, TickInterval: 5 * time.Millisecond}
	if len(c.nodes) > 1 {
		l, err := net.Listen("tcp", nd.raftAddr)
		if err != nil {
			c.t.Fatal(err)
		}
		cfg.Peers, cfg.RaftListener = c.peers, l
	}
	srv, err := c.open(cfg)
	if err != nil {
		c.t.Fatalf("start n%d: %v", id, err)
	}
	hl, err := net.Listen("tcp", nd.httpAddr)
	if err != nil {
		c.t.Fatal(err)
	}
	nd.srv = srv
	nd.httpSrv = &http.Server{Handler: srv.Handler()}
	go nd.httpSrv.Serve(hl)
}

// StopNode stops node id. Its data directory survives for StartNode.
func (c *Cluster) StopNode(id uint64) {
	nd := c.nodes[id-1]
	if nd.srv == nil {
		return
	}
	nd.httpSrv.Close()
	nd.srv.Close()
	nd.srv = nil
}

// Leader waits up to 10 seconds for a leader and returns its ID.
func (c *Cluster) Leader() uint64 {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		var best, bestTerm uint64
		for _, nd := range c.nodes {
			if nd.srv == nil {
				continue
			}
			if st := nd.srv.Status(); st.Role == "leader" && st.Term > bestTerm {
				best, bestTerm = nd.id, st.Term
			}
		}
		if best != 0 {
			return best
		}
		select {
		case <-ctx.Done():
			c.t.Fatal("no leader within 10s")
		case <-time.After(5 * time.Millisecond):
		}
	}
}
