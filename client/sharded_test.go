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
	"slices"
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
		if !st.InUse.Equal(cfg) || !st.Newest.Equal(cfg) || len(st.Controller) != 3 || len(st.Groups) != 2 {
			return fmt.Sprintf("Status = %+v", st)
		}
		for id, nodes := range st.Groups {
			leaders := 0
			for _, n := range nodes {
				if n.Err != nil || n.Group != uint64(id) || n.Shards != 32 || n.Config != 1 || n.Keys != owned[id] || n.Keys == 0 {
					return fmt.Sprintf("group %d should hold %d keys: %+v", id, owned[id], n)
				}
				if n.Role == "leader" {
					leaders++
				}
			}
			if len(nodes) != 3 || leaders != 1 {
				return fmt.Sprintf("group %d has %d nodes and %d leaders", id, len(nodes), leaders)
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
	if st, err := hasty.Status(ctx); err != nil || st.Newest.Num != 0 || st.InUse.Num != 0 || len(st.Groups) != 0 || st.Controller[0].Err != nil {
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

// fakeController answers every GET /configs/... with the next of its
// configurations, and keeps answering with the last one.
type fakeController struct {
	mu      sync.Mutex
	configs []shard.Config
	asked   int
}

func (f *fakeController) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if want := fmt.Sprintf("/configs/%d", shard.InUse); r.Method != http.MethodGet || r.URL.Path != want {
		http.Error(w, "this test expects only GET "+want, http.StatusBadRequest)
		return
	}
	cfg := f.configs[min(f.asked, len(f.configs)-1)]
	f.asked++
	json.NewEncoder(w).Encode(cfg)
}

// TestShardedRefreshesOnWrongGroup gives the client a configuration that
// sends it to the wrong group, twice, and then the right one.
func TestShardedRefreshesOnWrongGroup(t *testing.T) {
	q, cfg := startSharded(t, 3, 1, 2)
	swapped := cfg.Clone()
	for i, g := range swapped.Shards {
		swapped.Shards[i] = 3 - g
	}
	ready := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	for i := range 20 { // from now on, no group refuses its own keys
		if err := ready.Put(ctx, fmt.Sprintf("k%d", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	fake := &fakeController{configs: []shard.Config{swapped, swapped, cfg}}
	front := httptest.NewServer(fake)
	defer front.Close()
	s := newSharded(t, client.Options{Servers: []string{front.URL}})
	if err := s.Append(ctx, "color", []byte("blue;")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	asked := fake.asked
	if asked < 3 {
		t.Errorf("the client read the configuration %d times, want 3", asked)
	}
	for i := range 20 { // the good configuration is kept
		if err := s.Append(ctx, fmt.Sprintf("k%d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if fake.asked != asked {
		t.Errorf("the client read the configuration %d times more, although it was good", fake.asked-asked)
	}
	if v, _, err := ready.Get(ctx, "color"); err != nil || string(v) != "blue;" {
		t.Fatalf("color = %q, %v", v, err)
	}

	// If the configuration never gets better, the client gives up.
	stuck := httptest.NewServer(&fakeController{configs: []shard.Config{swapped}})
	defer stuck.Close()
	s = newSharded(t, client.Options{Servers: []string{stuck.URL}, Timeout: 300 * time.Millisecond})
	if err := s.Put(ctx, "color", nil); err == nil || !strings.Contains(err.Error(), "wrong group: shard") {
		t.Errorf("Put with a configuration that is always wrong: %v", err)
	}
}

// TestShardedStaysOnTheConfigurationInUse adds a group that is not even
// running, and removes one that has data. No key may seem lost: until data
// can move, clients and groups stay on the first configuration.
func TestShardedStaysOnTheConfigurationInUse(t *testing.T) {
	q, first := startSharded(t, 1, 1, 2)
	writer := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	for i := range 30 {
		if err := writer.Put(ctx, fmt.Sprint("k", i), []byte(fmt.Sprint("v", i))); err != nil {
			t.Fatal(err)
		}
	}
	ctl := newController(t, client.Options{Servers: q.Controller.URLs()})
	if _, err := ctl.Join(ctx, map[shard.GroupID][]string{3: {"http://127.0.0.1:1"}}); err != nil {
		t.Fatal(err)
	}
	if newest, err := ctl.Leave(ctx, 1); err != nil || newest.Num != 3 {
		t.Fatalf("Leave: %v, %v", newest, err)
	}
	fresh := newSharded(t, client.Options{Servers: q.Controller.URLs()})
	for _, c := range []*client.Sharded{writer, fresh} {
		for i := range 30 {
			if v, _, err := c.Get(ctx, fmt.Sprint("k", i)); err != nil || string(v) != fmt.Sprint("v", i) {
				t.Fatalf("k%d = %q, %v", i, v, err)
			}
		}
	}
	st, err := fresh.Status(ctx)
	if err != nil || st.Newest.Num != 3 || !st.InUse.Equal(first) || len(st.Groups) != 3 || st.Groups[3][0].Err == nil || st.Groups[1][0].Config != 1 {
		t.Errorf("Status = %+v, %v", st, err)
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

// flakyTransport loses the answer to every third request that changes a
// key, after the node has carried it out.
type flakyTransport struct {
	next http.RoundTripper
	n    atomic.Int32
}

func (f *flakyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := f.next.RoundTrip(r)
	if err == nil && resp.StatusCode == http.StatusNoContent && f.n.Add(1)%3 == 0 {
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
	transport := &flakyTransport{next: &http.Transport{}}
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
