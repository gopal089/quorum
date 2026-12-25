package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server/servertest"
	"github.com/gopal089/quorum/shard"
)

func newSharded(t *testing.T, opts client.Options) *client.Sharded {
	t.Helper()
	s, err := client.NewSharded(opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// startSharded starts a shard controller and data groups, and adds the
// groups with one Join. It returns the configuration that made.
func startSharded(t *testing.T, nodes int, groups ...shard.GroupID) (*servertest.Sharded, shard.Config) {
	t.Helper()
	q := servertest.StartSharded(t, nodes, groups...)
	cfg, err := newController(t, client.Options{Servers: q.Controller.URLs()}).Join(ctx, q.Join())
	if err != nil {
		t.Fatalf("Join: %v", err)
	}
	return q, cfg
}

// eventually tries check again and again until it returns "", for things that
// can look wrong for a moment, such as while a new leader is elected.
func eventually(t *testing.T, check func() string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		wrong := check()
		if wrong == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 10s, still: %s", wrong)
		}
	}
}

func TestShardedOperations(t *testing.T) {
	q, cfg := startSharded(t, 3, 1, 2)
	s := newSharded(t, client.Options{Servers: q.Controller.URLs()})

	want := make(map[string]string)
	owned := make(map[shard.GroupID]int) // keys left at the end, by group
	for i := range 40 {
		key := fmt.Sprintf("users/%d", i)
		if err := s.Put(ctx, key, []byte("v1")); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		if err := s.Append(ctx, key, []byte("+v2")); err != nil {
			t.Fatalf("Append(%q): %v", key, err)
		}
		if i%4 == 0 {
			if err := s.Delete(ctx, key); err != nil {
				t.Fatalf("Delete(%q): %v", key, err)
			}
			continue
		}
		want[key] = "v1+v2"
		owned[cfg.Shards[shard.Of(key)]]++
	}
	fresh := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	for i := range 40 {
		key := fmt.Sprintf("users/%d", i)
		v, found, err := fresh.Get(ctx, key)
		if err != nil || found != (want[key] != "") || string(v) != want[key] {
			t.Fatalf("Get(%q) = %q, %v, %v; want %q", key, v, found, err, want[key])
		}
	}

	// Each group holds the keys of its own shards and nothing else.
	eventually(t, func() string {
		st, err := s.Status(ctx)
		if err != nil {
			return err.Error()
		}
		if !st.Newest.Equal(cfg) || len(st.Controller) != 3 || len(st.Groups) != 2 {
			return fmt.Sprintf("Status = %+v", st)
		}
		for id, g := range st.Groups {
			leaders := 0
			for _, n := range g.Nodes {
				if n.Err != nil || n.Group != uint64(id) || n.Shards != 32 || n.Config != 1 || n.Keys != owned[id] || n.Keys == 0 {
					return fmt.Sprintf("group %d should hold %d keys: %+v", id, owned[id], n)
				}
				if n.Role == "leader" {
					leaders++
				}
			}
			if len(g.Nodes) != 3 || leaders != 1 || g.Finished != 1 || g.Left != 0 {
				return fmt.Sprintf("group %d has %d leaders: %+v", id, leaders, g)
			}
		}
		return ""
	})

	if err := s.Put(ctx, "", []byte("v")); code(err) != 400 {
		t.Errorf("Put with an empty key: %v, want a 400 StatusError", err)
	}
}

func TestShardedWaitsForTheFirstGroups(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2)
	hasty := newSharded(t, client.Options{Servers: q.Controller.URLs(), Timeout: 300 * time.Millisecond})
	if err := hasty.Put(ctx, "color", []byte("red")); err == nil || !strings.Contains(err.Error(), "no group has joined yet") {
		t.Fatalf("Put without any group: %v", err)
	}
	if st, err := hasty.Status(ctx); err != nil || st.Newest.Num != 0 || len(st.Groups) != 0 || st.Controller[0].Err != nil {
		t.Fatalf("Status without any group: %+v, %v", st, err)
	}

	patient := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	done := make(chan error, 1)
	go func() { done <- patient.Put(ctx, "color", []byte("blue")) }()
	time.Sleep(50 * time.Millisecond)
	if _, err := newController(t, client.Options{Servers: q.Controller.URLs()}).Join(ctx, q.Join()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Put while the groups joined: %v", err)
	}
	if v, _, err := hasty.Get(ctx, "color"); err != nil || string(v) != "blue" {
		t.Fatalf("color = %q, %v", v, err)
	}
}

// countingController passes requests on to a shard controller and counts
// them. If wrong is set, it answers with these owners whenever it is asked
// for a configuration.
type countingController struct {
	http.Handler
	wrong *shard.Config
	asked atomic.Int32
}

func newCountingController(t *testing.T, target string) *countingController {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	return &countingController{Handler: httputil.NewSingleHostReverseProxy(u)}
}

func (c *countingController) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.asked.Add(1)
	if name, ok := strings.CutPrefix(r.URL.Path, "/configs/"); ok && c.wrong != nil {
		cfg := *c.wrong
		if num, err := strconv.ParseUint(name, 10, 64); err == nil {
			cfg.Num = num
		}
		json.NewEncoder(w).Encode(cfg)
		return
	}
	c.Handler.ServeHTTP(w, r)
}

// change adds or removes groups and waits until all shards have moved.
func change(t *testing.T, q *servertest.Sharded, join map[shard.GroupID][]string, leave ...shard.GroupID) shard.Config {
	t.Helper()
	ctl := newController(t, client.Options{Servers: q.Controller.URLs()})
	var cfg shard.Config
	var err error
	if join != nil {
		cfg, err = ctl.Join(ctx, join)
	}
	for _, id := range leave {
		if err == nil {
			cfg, err = ctl.Leave(ctx, id)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() string {
		groups, err := ctl.Groups(ctx)
		if err != nil {
			return err.Error()
		}
		for id := range cfg.Groups {
			if groups[id].Finished < cfg.Num {
				return fmt.Sprintf("group %d has only finished configuration %d, not %d", id, groups[id].Finished, cfg.Num)
			}
		}
		return ""
	})
	return cfg
}

// TestShardedFollowsTheShards moves shards away from under a client that has
// read the configuration before. It finds them again, and asks the shard
// controller only when it has to.
func TestShardedFollowsTheShards(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2, 3)
	change(t, q, q.Join(1, 2))
	front := newCountingController(t, q.Controller.URL(1))
	srv := httptest.NewServer(front)
	defer srv.Close()
	s := newSharded(t, client.Options{Servers: []string{srv.URL}})
	const keys = 40
	round := func(n int) (asked int32) {
		t.Helper()
		before := front.asked.Load()
		for i := range keys {
			key := fmt.Sprintf("k%d", i)
			if err := s.Append(ctx, key, []byte("x")); err != nil {
				t.Fatalf("Append(%s): %v", key, err)
			}
			if v, _, err := s.Get(ctx, key); err != nil || string(v) != strings.Repeat("x", n) {
				t.Fatalf("Get(%s) = %q, %v; want %d times x", key, v, err, n)
			}
		}
		return front.asked.Load() - before
	}
	round(1)
	if n := round(2); n != 0 {
		t.Errorf("the client asked the shard controller %d times, although nothing had changed", n)
	}
	change(t, q, q.Join(3))
	if n := round(3); n == 0 || n > 3 {
		t.Errorf("after one change, the client asked the shard controller %d times", n)
	}
	change(t, q, nil, 1)
	q.Groups[1].StopNode(1) // it has nothing left, and does not even answer any more
	if n := round(4); n == 0 || n > 10 {
		t.Errorf("after a group was shut down, the client asked the shard controller %d times", n)
	}
	if n := round(5); n != 0 {
		t.Errorf("the client asked the shard controller %d times more", n)
	}

	// If the controller always names the other group, the client gives up.
	wrong, err := newController(t, client.Options{Servers: q.Controller.URLs()}).Query(ctx, shard.Latest)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range wrong.Shards {
		wrong.Shards[i] = 5 - id
	}
	front.wrong = &wrong
	lost := newSharded(t, client.Options{Servers: []string{srv.URL}, Timeout: 300 * time.Millisecond})
	if err := lost.Put(ctx, "color", nil); err == nil || !strings.Contains(err.Error(), "wrong group: shard") {
		t.Errorf("Put with a configuration that is always wrong: %v", err)
	}
}

// TestShardedWhileGroupsJoinAndLeave keeps three clients busy, which lose
// every fifth answer, while groups join, leave, are shut down, and come back
// with empty disks. Every append must be there exactly once, in order.
func TestShardedWhileGroupsJoinAndLeave(t *testing.T) {
	q := servertest.StartSharded(t, 3, 1, 2, 3)
	change(t, q, q.Join(1, 2))
	const writers, keys = 3, 9
	var (
		wg   sync.WaitGroup
		stop atomic.Bool
		sent [writers][keys]int
	)
	key := func(w, k int) string { return fmt.Sprintf("w%d/k%d", w, k) }
	for w := range writers {
		s := newSharded(t, client.Options{Servers: q.Controller.URLs(), Transport: &flakyTransport{next: &http.Transport{}, every: 5}, Timeout: 30 * time.Second})
		wg.Go(func() {
			for n := 0; !stop.Load(); n++ {
				k := n % keys
				if err := s.Append(ctx, key(w, k), []byte(fmt.Sprintf("%d;", sent[w][k]))); err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
				sent[w][k]++
			}
		})
	}
	change(t, q, q.Join(3))
	change(t, q, nil, 1)
	ctl := newController(t, client.Options{Servers: q.Controller.URLs()})
	eventually(t, func() string {
		groups, err := ctl.Groups(ctx)
		if err != nil || !groups[1].SafeToStop {
			return fmt.Sprintf("group 1 is still needed: %+v, %v", groups[1], err)
		}
		return ""
	})
	for id := uint64(1); id <= 3; id++ {
		q.Groups[1].StopNode(id)
	}
	q.Groups[1] = servertest.StartGroup(t, 3, 1, q.Controller.URLs()) // new servers, empty disks
	change(t, q, q.Join(1))
	change(t, q, nil, 2)
	change(t, q, q.Join(2))
	stop.Store(true)
	wg.Wait()

	reader := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	total := 0
	for w := range writers {
		for k := range keys {
			var want strings.Builder
			for n := range sent[w][k] {
				fmt.Fprintf(&want, "%d;", n)
			}
			total += sent[w][k]
			if v, _, err := reader.Get(ctx, key(w, k)); err != nil || string(v) != want.String() {
				t.Errorf("%s = %q, %v; want %q", key(w, k), v, err, want.String())
			}
		}
	}
	if total < 100 {
		t.Errorf("only %d appends happened; the test shows little", total)
	}
	t.Logf("%d appends, each there exactly once, while the shards moved five times", total)
	st, err := reader.Status(ctx)
	if err != nil || st.Newest.Num != 6 || len(st.Groups) != 3 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	for id, g := range st.Groups {
		if node, ok := g.Latest(); !ok || g.Left != 0 || node.Config != 6 || node.Shards != st.Newest.Owned()[id] || node.Arriving+node.Leaving != 0 {
			t.Errorf("group %d: %+v", id, g)
		}
	}
}

func TestShardedKeepsWorkingWhenLeadersStop(t *testing.T) {
	q, cfg := startSharded(t, 3, 1, 2)
	s := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	keys := map[shard.GroupID]string{}
	for i := 0; len(keys) < 2; i++ {
		key := fmt.Sprint("log", i)
		keys[cfg.Shards[shard.Of(key)]] = key
	}
	appendTo := func(token string) {
		t.Helper()
		for id, key := range keys {
			if err := s.Append(ctx, key, []byte(token)); err != nil {
				t.Fatalf("Append(%s) in group %d: %v", token, id, err)
			}
		}
	}
	appendTo("a;")
	for _, g := range q.Groups {
		g.StopNode(g.Leader())
	}
	q.Controller.StopNode(q.Controller.Leader())
	appendTo("b;")
	fresh := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	for id, key := range keys {
		if v, _, err := fresh.Get(ctx, key); err != nil || string(v) != "a;b;" {
			t.Fatalf("%s in group %d = %q, %v", key, id, v, err)
		}
	}

	// A client that knows the configuration does not need the controller.
	for id := uint64(1); id <= 3; id++ {
		q.Controller.StopNode(id)
	}
	appendTo("c;")
	lost := newSharded(t, client.Options{Servers: q.Controller.URLs(), Timeout: 300 * time.Millisecond, AttemptTimeout: 100 * time.Millisecond})
	if _, _, err := lost.Get(ctx, "k"); err == nil || !strings.Contains(err.Error(), "find the group for shard") {
		t.Errorf("Get without any controller: %v", err)
	}
	if st, err := lost.Status(ctx); err == nil || len(st.Controller) != 3 || st.Controller[0].Err == nil {
		t.Errorf("Status without any controller: %+v, %v", st, err)
	}
}

// flakyTransport loses the answer to one in every so many requests that
// change a key, after the node has carried it out.
type flakyTransport struct {
	next  http.RoundTripper
	every int32
	n     atomic.Int32
}

func (f *flakyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := f.next.RoundTrip(r)
	if err == nil && resp.StatusCode == http.StatusNoContent && f.n.Add(1)%f.every == 0 {
		resp.Body.Close()
		return nil, errors.New("the answer got lost")
	}
	return resp, err
}

// TestShardedAppliesOnce appends to keys of both groups in turn while
// answers get lost. The groups share the client's one sequence of numbers:
// each sees only some of them, and must still recognise every retry.
func TestShardedAppliesOnce(t *testing.T) {
	q, cfg := startSharded(t, 3, 1, 2)
	transport := &flakyTransport{next: &http.Transport{}, every: 3}
	s := newSharded(t, client.Options{Servers: q.Controller.URLs(), Transport: transport})
	want := make(map[string]*bytes.Buffer)
	used := make(map[shard.GroupID]bool)
	for i := range 60 {
		key, token := fmt.Sprint("log", i%7), fmt.Sprintf("%d;", i)
		if err := s.Append(ctx, key, []byte(token)); err != nil {
			t.Fatal(err)
		}
		if want[key] == nil {
			want[key] = new(bytes.Buffer)
		}
		want[key].WriteString(token)
		used[cfg.Shards[shard.Of(key)]] = true
	}
	if len(used) != 2 || transport.n.Load() < 60 {
		t.Fatalf("setup: the keys are in groups %v, and %d answers arrived or got lost", slices.Collect(maps.Keys(used)), transport.n.Load())
	}
	for key, w := range want {
		if v, _, err := s.Get(ctx, key); err != nil || string(v) != w.String() {
			t.Errorf("%s = %q, %v; want %q", key, v, err, w)
		}
	}
}

func TestShardedConcurrentCallsAreSerialized(t *testing.T) {
	q, _ := startSharded(t, 1, 1, 2)
	s := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			if err := s.Append(ctx, fmt.Sprint("log", i%4), []byte("x")); err != nil {
				t.Error(err)
			}
			if _, err := s.Status(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for i := range 4 {
		if v, _, err := s.Get(ctx, fmt.Sprint("log", i)); err != nil || string(v) != "xxxxx" {
			t.Errorf("log%d = %q, %v", i, v, err)
		}
	}
}

// TestUnshardedClientAtADataGroup uses the plain client on one group of a
// sharded Quorum. It cannot find another group's keys, and says so at once
// rather than trying until its time is up.
func TestUnshardedClientAtADataGroup(t *testing.T) {
	q, cfg := startSharded(t, 1, 1, 2)
	c := newClient(t, client.Options{Servers: q.Groups[1].URLs()})
	for deadline := time.Now().Add(10 * time.Second); c.Status(ctx)[0].Config == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("group 1 got no configuration within 10s")
		}
	}
	for i := range 20 {
		key := fmt.Sprint("k", i)
		short, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := c.Put(short, key, []byte("v"))
		cancel()
		if cfg.Shards[shard.Of(key)] == 1 {
			if err != nil {
				t.Errorf("Put(%s): %v", key, err)
			}
		} else if code(err) != http.StatusMisdirectedRequest || !strings.Contains(err.Error(), "belongs to group 2") {
			t.Errorf("Put(%s): %v, want wrong group", key, err)
		}
	}
}

func TestNewShardedValidatesServers(t *testing.T) {
	for _, servers := range [][]string{nil, {"ftp://host:1"}} {
		if _, err := client.NewSharded(client.Options{Servers: servers}); err == nil {
			t.Errorf("NewSharded(%q) succeeded", servers)
		}
	}
	if id := newSharded(t, client.Options{Servers: []string{"http://h:1"}, ClientID: 7}).ID(); id != 7 {
		t.Errorf("ID = %d, want 7", id)
	}
}
