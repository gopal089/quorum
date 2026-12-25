package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopal089/quorum/internal/testport"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
)

// testNode is one node of an in-process test cluster: a real Server with a
// real Raft log on disk and real gRPC to its peers on localhost.
type testNode struct {
	id       uint64
	dir      string
	raftAddr string
	httpAddr string
	srv      *Server
	httpSrv  *http.Server
}

type testCluster struct {
	t       *testing.T
	nodes   map[uint64]*testNode
	peers   map[uint64]string
	urls    map[uint64]string
	tweak   func(*Config) // optional changes to every node's config
	httpCli *http.Client
}

// newCluster starts n nodes. With n == 1 the node runs alone, without a
// transport.
func newCluster(t *testing.T, n int, tweak func(*Config)) *testCluster {
	t.Helper()
	c := &testCluster{
		t: t, nodes: make(map[uint64]*testNode), peers: make(map[uint64]string),
		urls: make(map[uint64]string), tweak: tweak,
		httpCli: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	root := t.TempDir()
	for id := uint64(1); id <= uint64(n); id++ {
		node := &testNode{id: id, dir: filepath.Join(root, fmt.Sprintf("n%d", id)),
			raftAddr: testport.Addr(t), httpAddr: testport.Addr(t)}
		c.nodes[id] = node
		c.peers[id] = node.raftAddr
		c.urls[id] = "http://" + node.httpAddr
	}
	if n == 1 {
		c.peers = nil
	}
	for id := range c.nodes {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) start(id uint64) {
	c.t.Helper()
	node := c.nodes[id]
	cfg := Config{ID: id, DataDir: node.dir, Peers: c.peers, ClientURLs: c.urls, TickInterval: 5 * time.Millisecond}
	if len(c.peers) > 1 {
		l, err := net.Listen("tcp", node.raftAddr)
		if err != nil {
			c.t.Fatal(err)
		}
		cfg.RaftListener = l
	}
	if c.tweak != nil {
		c.tweak(&cfg)
	}
	srv, err := Open(cfg)
	if err != nil {
		c.t.Fatalf("start n%d: %v", id, err)
	}
	hl, err := net.Listen("tcp", node.httpAddr)
	if err != nil {
		c.t.Fatal(err)
	}
	node.srv = srv
	node.httpSrv = &http.Server{Handler: srv.Handler()}
	go node.httpSrv.Serve(hl)
}

// stop shuts node id down. Its data directory survives.
func (c *testCluster) stop(id uint64) {
	node := c.nodes[id]
	if node.srv == nil {
		return
	}
	node.httpSrv.Close()
	node.srv.Close()
	node.srv = nil
}

func (c *testCluster) running() []*testNode {
	var out []*testNode
	for id := uint64(1); id <= uint64(len(c.nodes)); id++ {
		if n := c.nodes[id]; n.srv != nil {
			out = append(out, n)
		}
	}
	return out
}

func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// leader waits for a running node to be leader and returns it.
func (c *testCluster) leader() *testNode {
	c.t.Helper()
	var lead *testNode
	waitFor(c.t, 10*time.Second, "a leader", func() bool {
		var best uint64
		lead = nil
		for _, n := range c.running() {
			if st := n.srv.Status(); st.Role == raft.Leader.String() && st.Term > best {
				lead, best = n, st.Term
			}
		}
		return lead != nil
	})
	return lead
}

// do runs cmd on whichever node is leader, retrying through elections.
func (c *testCluster) do(cmd kv.Command) kv.Result {
	c.t.Helper()
	res, err := c.tryDo(cmd)
	if err != nil {
		c.t.Fatal(err)
	}
	return res
}

// tryDo is do without failing the test, for use from other goroutines
// (t.Fatal must only be called from the test's own goroutine).
func (c *testCluster) tryDo(cmd kv.Command) (kv.Result, error) {
	const patience = 30 * time.Second // a busy machine can be slow
	deadline := time.Now().Add(patience)
	for {
		lead, err := c.waitLeader(time.Until(deadline))
		if err != nil {
			return kv.Result{}, fmt.Errorf("Do(%v %q): %w", cmd.Op, cmd.Key, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		res, err := lead.srv.Do(ctx, cmd)
		cancel()
		if err == nil {
			return res, nil
		}
		var nl *NotLeaderError
		if !errors.As(err, &nl) && !errors.Is(err, ErrProposalDropped) && !errors.Is(err, context.DeadlineExceeded) {
			return kv.Result{}, fmt.Errorf("Do(%v %q): %w", cmd.Op, cmd.Key, err)
		}
		if time.Now().After(deadline) {
			return kv.Result{}, fmt.Errorf("Do(%v %q) kept failing for %v: %w", cmd.Op, cmd.Key, patience, err)
		}
	}
}

// waitLeader waits up to within for a running node to be leader.
func (c *testCluster) waitLeader(within time.Duration) (*testNode, error) {
	deadline := time.Now().Add(within)
	for {
		var lead *testNode
		var best uint64
		for _, n := range c.running() {
			// Not n.srv.Status(): that goes through all keys for a fingerprint,
			// which is a lot of work before every single write.
			if st := n.srv.status.Load(); st.Role == raft.Leader && st.Term > best {
				lead, best = n, st.Term
			}
		}
		if lead != nil {
			return lead, nil
		}
		if time.Now().After(deadline) {
			return nil, errors.New("no leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitConverged waits until every running node has applied its whole log
// and all have the same log length and state hash.
func (c *testCluster) waitConverged() {
	c.t.Helper()
	waitFor(c.t, 10*time.Second, "all nodes to converge", func() bool {
		nodes := c.running()
		first := nodes[0].srv.Status()
		for _, n := range nodes {
			st := n.srv.Status()
			if st.Applied != st.LastIndex || st.Commit != st.LastIndex ||
				st.LastIndex != first.LastIndex || st.StateHash != first.StateHash {
				return false
			}
		}
		return true
	})
}

func put(k, v string) kv.Command { return kv.Command{Op: kv.OpPut, Key: k, Value: []byte(v)} }
func get(k string) kv.Command    { return kv.Command{Op: kv.OpGet, Key: k} }

func TestSingleNode(t *testing.T) {
	c := newCluster(t, 1, nil)
	c.do(put("color", "blue"))
	c.do(kv.Command{Op: kv.OpAppend, Key: "color", Value: []byte("!")})
	c.do(put("gone", "x"))
	c.do(kv.Command{Op: kv.OpDelete, Key: "gone"})
	if res := c.do(get("color")); string(res.Value) != "blue!" {
		t.Fatalf("color = %q, want %q", res.Value, "blue!")
	}

	// Restarting rebuilds the store from the Raft log.
	c.stop(1)
	c.start(1)
	if res := c.do(get("color")); string(res.Value) != "blue!" {
		t.Fatalf("after restart color = %q, want %q", res.Value, "blue!")
	}
	if res := c.do(get("gone")); res.Found {
		t.Fatal("deleted key came back after restart")
	}
}

func TestClusterReplicatesToEveryNode(t *testing.T) {
	c := newCluster(t, 3, nil)
	for i := range 20 {
		c.do(put(fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i)))
	}
	c.waitConverged()
	for _, n := range c.running() {
		if st := n.srv.Status(); st.Keys != 20 {
			t.Fatalf("n%d has %d keys, want 20", n.id, st.Keys)
		}
		// Every replica applied the same commands: read n's own store.
		res, err := n.srv.kv.Apply(get("k07"))
		if err != nil || string(res.Value) != "v07" {
			t.Fatalf("n%d: k07 = %q, %v", n.id, res.Value, err)
		}
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newCluster(t, 3, heavyLoad) // the leader must not change on a slow machine
	lead := c.leader()
	c.waitConverged() // followers know the leader once its no-op commits
	var follower *testNode
	for _, n := range c.running() {
		if n != lead {
			follower = n
			break
		}
	}

	req, _ := http.NewRequest(http.MethodPut, c.urls[follower.id]+"/kv/color?x=1", strings.NewReader("blue"))
	resp, err := c.httpCli.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("follower answered %d, want 307", resp.StatusCode)
	}
	if got, want := resp.Header.Get("Location"), c.urls[lead.id]+"/kv/color?x=1"; got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
	if got := resp.Header.Get(HeaderLeader); got != fmt.Sprint(lead.id) {
		t.Fatalf("%s = %q, want %d", HeaderLeader, got, lead.id)
	}
	if st := follower.srv.Status(); st.Leader != lead.id || st.LeaderURL != c.urls[lead.id] {
		t.Fatalf("follower status = %+v", st)
	}
}

func TestNoLeaderMeansRetryLater(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.stop(2)
	c.stop(3)
	n1 := c.nodes[1]
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// Without a majority there is never a leader.
	time.Sleep(300 * time.Millisecond)
	_, err := n1.srv.Do(ctx, put("k", "v"))
	var nl *NotLeaderError
	if !errors.As(err, &nl) || nl.Leader != 0 {
		t.Fatalf("Do with no majority = %v, want NotLeaderError with no leader", err)
	}
	resp, err := http.DefaultClient.Do(mustRequest(t, http.MethodPut, c.urls[1]+"/kv/k", "v", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("PUT with no leader = %d (Retry-After %q), want 503 with Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func mustRequest(t *testing.T, method, url, body string, headers map[string]string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return req
}

func TestHTTPExactlyOnce(t *testing.T) {
	c := newCluster(t, 3, heavyLoad) // the leader must not change on a slow machine
	url := c.urls[c.leader().id] + "/kv/log"
	send := func(method, body string, headers map[string]string) *http.Response {
		t.Helper()
		resp, err := c.httpCli.Do(mustRequest(t, method, url, body, headers))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
	ids := func(seq string) map[string]string { return map[string]string{HeaderClientID: "77", HeaderSeq: seq} }

	if r := send(http.MethodPost, "a;", ids("1")); r.StatusCode != http.StatusNoContent || r.Header.Get(HeaderDuplicate) != "" {
		t.Fatalf("first append: %d duplicate=%q", r.StatusCode, r.Header.Get(HeaderDuplicate))
	}
	// The client did not hear back and retries the same request.
	if r := send(http.MethodPost, "a;", ids("1")); r.StatusCode != http.StatusNoContent || r.Header.Get(HeaderDuplicate) != "true" {
		t.Fatalf("retried append: %d duplicate=%q, want 204 marked duplicate", r.StatusCode, r.Header.Get(HeaderDuplicate))
	}
	if r := send(http.MethodPost, "b;", ids("2")); r.StatusCode != http.StatusNoContent {
		t.Fatalf("second append: %d", r.StatusCode)
	}
	if r := send(http.MethodPost, "late;", ids("1")); r.StatusCode != http.StatusConflict {
		t.Fatalf("stale request: %d, want 409", r.StatusCode)
	}
	if res := c.do(get("log")); string(res.Value) != "a;b;" {
		t.Fatalf("log = %q, want %q: a retry was applied twice", res.Value, "a;b;")
	}

	for name, h := range map[string]map[string]string{
		"id without seq": {HeaderClientID: "1"},
		"zero id":        {HeaderClientID: "0", HeaderSeq: "1"},
		"zero seq":       {HeaderClientID: "1", HeaderSeq: "0"},
		"not a number":   {HeaderClientID: "x", HeaderSeq: "1"},
	} {
		if r := send(http.MethodPut, "v", h); r.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %d, want 400", name, r.StatusCode)
		}
	}
}

func TestHTTPAPI(t *testing.T) {
	c := newCluster(t, 1, nil)
	base := c.urls[c.leader().id]
	steps := []struct {
		method, path, body string
		want               int
		wantBody           string
	}{
		{"PUT", "/kv/users/42/name", "Ada", 204, ""},
		{"GET", "/kv/users/42/name", "", 200, "Ada"},
		{"POST", "/kv/users/42/name", " Lovelace", 204, ""},
		{"GET", "/kv/users/42/name", "", 200, "Ada Lovelace"},
		{"DELETE", "/kv/users/42/name", "", 204, ""},
		{"GET", "/kv/users/42/name", "", 404, ""},
		{"PUT", "/kv/", "no key", 400, ""},
		{"PUT", "/kv/big", strings.Repeat("v", kv.MaxValueSize+1), 413, ""},
		{"PATCH", "/kv/x", "", 405, ""},
		{"GET", "/healthz", "", 200, "ok\n"},
	}
	for _, st := range steps {
		resp, err := c.httpCli.Do(mustRequest(t, st.method, base+st.path, st.body, nil))
		if err != nil {
			t.Fatal(err)
		}
		body := readAll(resp)
		if resp.StatusCode != st.want || (st.wantBody != "" && body != st.wantBody) {
			t.Errorf("%s %s = %d %q, want %d %q", st.method, st.path[:min(len(st.path), 30)], resp.StatusCode, body, st.want, st.wantBody)
		}
	}
}

func readAll(resp *http.Response) string {
	defer resp.Body.Close()
	var b strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		b.Write(buf[:n])
		if err != nil {
			return b.String()
		}
	}
}

// TestRestartRebuildsStateAndSessions stops every node and starts them
// again: the data and the exactly-once session table must both come back
// from the Raft log, so a retry after the restart is still recognized.
func TestRestartRebuildsStateAndSessions(t *testing.T) {
	c := newCluster(t, 3, nil)
	for seq := uint64(1); seq <= 10; seq++ {
		c.do(kv.Command{Op: kv.OpAppend, Key: "log", Value: []byte(fmt.Sprintf("%d;", seq)), ClientID: 9, Seq: seq})
	}
	c.waitConverged()
	hash := c.nodes[1].srv.Status().StateHash

	for id := range c.nodes {
		c.stop(id)
	}
	for id := range c.nodes {
		c.start(id)
	}
	c.waitConverged()
	if got := c.nodes[1].srv.Status().StateHash; got != hash {
		t.Fatalf("state hash %s after restart, want %s", got, hash)
	}
	res := c.do(kv.Command{Op: kv.OpAppend, Key: "log", Value: []byte("10;"), ClientID: 9, Seq: 10})
	if !res.Duplicate {
		t.Fatal("a retry of request 10 after the restart was applied again")
	}
	if got := c.do(get("log")); string(got.Value) != "1;2;3;4;5;6;7;8;9;10;" {
		t.Fatalf("log = %q", got.Value)
	}
}

func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.do(put("before", "1"))
	old := c.leader()
	c.stop(old.id)

	c.do(put("after", "2")) // the two survivors elect a new leader
	if c.leader() == old {
		t.Fatal("stopped node still counted as leader")
	}
	c.start(old.id) // the old leader comes back as a follower and catches up
	c.waitConverged()
	if res, _ := c.nodes[old.id].srv.kv.Apply(get("after")); string(res.Value) != "2" {
		t.Fatalf("restarted old leader has after=%q", res.Value)
	}
}

// failingPersister fails every Save after the first n.
type failingPersister struct {
	inner persister
	mu    sync.Mutex
	left  int
}

func (f *failingPersister) Save(hs raft.HardState, entries []raft.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.left == 0 {
		return errors.New("disk on fire")
	}
	f.left--
	return f.inner.Save(hs, entries)
}

func (f *failingPersister) SaveSnapshot(snap raft.Snapshot) error {
	return f.inner.SaveSnapshot(snap)
}

func TestFailedSaveStopsTheNode(t *testing.T) {
	c := newCluster(t, 1, func(cfg *Config) {
		// The first save (the election and the no-op) works; the next fails.
		cfg.wrapPersister = func(p persister) persister { return &failingPersister{inner: p, left: 1} }
	})
	srv := c.leader().srv
	// This write needs a save, which fails: the write must not succeed, and
	// the node must stop.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := srv.Do(ctx, put("k", "v")); err == nil || !strings.Contains(err.Error(), "node stopped") {
		t.Fatalf("Do when the save fails = %v, want a node-stopped error", err)
	}
	select {
	case <-srv.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("node kept running after a save failed")
	}
	if err := srv.Err(); err == nil || !strings.Contains(err.Error(), "disk on fire") {
		t.Fatalf("Err() = %v, want the save failure", err)
	}
	if _, err := srv.Do(context.Background(), put("k2", "v")); err == nil {
		t.Fatal("a stopped node accepted a write")
	}
}
