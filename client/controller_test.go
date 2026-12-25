package client_test

import (
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server/servertest"
	"github.com/gopal089/quorum/shard"
)

func newController(t *testing.T, opts client.Options) *client.Controller {
	t.Helper()
	c, err := client.NewController(opts)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func code(err error) int {
	var se *client.StatusError
	if errors.As(err, &se) {
		return se.Code
	}
	return 0
}

func TestController(t *testing.T) {
	cluster := servertest.StartController(t, 3)
	c := newController(t, client.Options{Servers: cluster.URLs()})

	if cfg, err := c.Query(ctx, shard.Latest); err != nil || cfg.Num != 0 || len(cfg.Groups) != 0 {
		t.Fatalf("the newest configuration at first: %v, %v", cfg, err)
	}
	if _, err := c.Query(ctx, 1); !errors.Is(err, shard.ErrUnknownConfig) {
		t.Fatalf("Query(1) before there is one: %v", err)
	}
	one, err := c.Join(ctx, map[shard.GroupID][]string{1: {"http://a:1", "http://a:2"}, 2: {"http://b:1"}})
	if err != nil || one.Num != 1 || !maps.Equal(one.Owned(), map[shard.GroupID]int{1: 32, 2: 32}) {
		t.Fatalf("Join of two groups: %v, %v", one, err)
	}
	if _, err := c.Join(ctx, map[shard.GroupID][]string{3: {"http://c:1"}, 2: {"http://d:1"}}); code(err) != 409 || !strings.Contains(err.Error(), "already exists: group 2") {
		t.Fatalf("Join with a group that is there: %v", err)
	}
	if _, err := c.Join(ctx, map[shard.GroupID][]string{3: {"http://a:2"}}); code(err) != 409 || !strings.Contains(err.Error(), "http://a:2 is in group 1") {
		t.Fatalf("Join with another group's server: %v", err)
	}
	if _, err := c.Join(ctx, map[shard.GroupID][]string{3: {"http://c:1"}, 4: {"http://c:1"}}); code(err) != 400 || !strings.Contains(err.Error(), "two groups") {
		t.Fatalf("Join of two groups with the same server: %v", err)
	}
	if _, err := c.Leave(ctx, 3); code(err) != 404 {
		t.Fatalf("Leave of an unknown group: %v", err)
	}

	cluster.StopNode(cluster.Leader())
	two, err := c.Leave(ctx, 1)
	if err != nil || two.Num != 2 || two.Owned()[2] != 64 {
		t.Fatalf("Leave after the leader stopped: %v, %v", two, err)
	}
	if _, err := c.Leave(ctx, 2); code(err) != 409 || !strings.Contains(err.Error(), "the last group cannot leave") {
		t.Fatalf("Leave of the last group: %v", err)
	}
	for num, want := range map[uint64]shard.Config{1: one, 2: two, shard.Latest: two} {
		if got, err := c.Query(ctx, num); err != nil || !got.Equal(want) {
			t.Errorf("Query(%d) = %v, %v; want %v", num, got, err, want)
		}
	}

	// Reports are kept, and tell when group 1 can be stopped.
	if _, err := c.Do(ctx, shard.Command{Op: shard.OpFinish, Group: 9, Num: 1}); code(err) != 404 {
		t.Errorf("a report about an unknown group: %v", err)
	}
	for i, tc := range []struct {
		group     shard.GroupID
		finished  uint64
		stoppable bool
	}{{2, 1, false}, {1, 1, false}, {1, 2, true}, {2, 2, true}} {
		if _, err := c.Do(ctx, shard.Command{Op: shard.OpFinish, Group: tc.group, Num: tc.finished}); err != nil {
			t.Fatal(err)
		}
		groups, err := c.Groups(ctx)
		if err != nil || len(groups) != 2 || groups[tc.group].Finished != tc.finished || groups[1].SafeToStop != tc.stoppable ||
			groups[2].SafeToStop || groups[1].Left != 2 || len(groups[1].Servers) != 2 {
			t.Errorf("Groups after report %d: %+v, %v", i, groups, err)
		}
	}

	reachable := 0
	for _, st := range c.Status(ctx) {
		if st.Err == nil {
			reachable++
		}
	}
	if reachable != 2 {
		t.Errorf("%d nodes answered for their status, want 2", reachable)
	}
}

// TestControllerRetryAppliesOnce loses the answer to a Join that was
// carried out. The retry must get that answer, not "the group already
// exists".
func TestControllerRetryAppliesOnce(t *testing.T) {
	cluster := servertest.StartController(t, 3)
	proxy := &lossyProxy{target: cluster.URL(cluster.Leader())}
	proxy.lose.Store(1)
	front := httptest.NewServer(proxy)
	defer front.Close()
	c := newController(t, client.Options{Servers: []string{front.URL}})
	if cfg, err := c.Join(ctx, map[shard.GroupID][]string{1: {"http://a:1"}}); err != nil || cfg.Num != 1 {
		t.Fatalf("Join through a lossy network: %v, %v", cfg, err)
	}
}

func TestBadAnswersFromTheController(t *testing.T) {
	good, err := shard.NewHistory()[0].Join(map[shard.GroupID][]string{1: {"http://a:1"}})
	if err != nil {
		t.Fatal(err)
	}
	impossible := good.Clone()
	impossible.Shards[5] = 9
	for name, body := range map[string]any{"not a configuration": "hello", "not a possible configuration": impossible, "not a list of groups": "hello"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { json.NewEncoder(w).Encode(body) }))
		c := newController(t, client.Options{Servers: []string{srv.URL}})
		_, err := c.Query(ctx, 1)
		if strings.Contains(name, "groups") {
			_, err = c.Groups(ctx)
		}
		if err == nil || !strings.Contains(err.Error(), "the answer is "+name) {
			t.Errorf("%s: %v", name, err)
		}
		srv.Close()
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { json.NewEncoder(w).Encode(good) }))
	defer srv.Close()
	if _, err := newController(t, client.Options{Servers: []string{srv.URL}}).Query(ctx, 5); err == nil || !strings.Contains(err.Error(), "the answer is configuration 1") {
		t.Errorf("another configuration than asked for: %v", err)
	}
	if _, err := newController(t, client.Options{Servers: []string{"http://127.0.0.1:1"}}).Do(ctx, shard.Command{Op: 99}); !errors.Is(err, shard.ErrInvalidCommand) {
		t.Errorf("a command that does not exist: %v", err)
	}
	for _, servers := range [][]string{nil, {"ftp://host:1"}} {
		if _, err := client.NewController(client.Options{Servers: servers}); err == nil {
			t.Errorf("NewController(%q) succeeded", servers)
		}
	}
}
