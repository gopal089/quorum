package server_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server"
	"github.com/gopal089/quorum/server/servertest"
	"github.com/gopal089/quorum/shard"
)

// keyIn returns a key whose shard belongs to group id in cfg.
func keyIn(t *testing.T, cfg shard.Config, id shard.GroupID) string {
	t.Helper()
	for i := range 10_000 {
		if key := fmt.Sprintf("key%d", i); cfg.Shards[shard.Of(key)] == id {
			return key
		}
	}
	t.Fatalf("group %d owns no shard in %v", id, cfg)
	return ""
}

func TestGroupServesOnlyItsShards(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2, 3)
	ctl := q.Controller.URL(1)
	q.Controller.Leader()
	url := make(map[shard.GroupID]string)
	for id, g := range q.Groups {
		g.Leader()
		url[id] = g.URL(1)
	}

	// Without a configuration, a group owns nothing.
	if a := send(t, "PUT", url[1]+"/kv/color", "blue", 5, 1); a.code != http.StatusMisdirectedRequest ||
		a.header.Get(server.HeaderWrongGroup) != "0" || !strings.Contains(a.body, "no configuration yet") {
		t.Fatalf("a PUT before the first configuration: %+v", a)
	}
	if st := q.Groups[1].Node(1).Status(); st.Group != 1 || st.Config != 0 || st.Shards != 0 {
		t.Fatalf("status before the first configuration: %+v", st)
	}

	// Groups 1 and 2 join together; group 3 comes too late for the first
	// configuration.
	cfg := send(t, "POST", ctl+"/groups", groupsJSON(t, q.Join(1, 2)), 1, 1).config(t)
	send(t, "POST", ctl+"/groups", groupsJSON(t, q.Join(3)), 1, 2)
	send(t, "DELETE", ctl+"/groups/1", "", 1, 3)
	if newest := send(t, "GET", ctl+"/configs/latest", "").config(t); newest.Num != 3 || newest.Owned()[1] != 0 || newest.Owned()[3] != 32 {
		t.Fatalf("setup: the newest configuration is %v", newest)
	}
	for id, shards := range map[shard.GroupID]int{1: 32, 2: 32, 3: 0} {
		waitFor(t, fmt.Sprintf("group %d to have its configuration", id), func() bool { return q.Groups[id].Node(1).Status().Config == 1 })
		if st := q.Groups[id].Node(1).Status(); st.Shards != shards {
			t.Errorf("group %d serves %d shards, want %d", id, st.Shards, shards)
		}
	}

	key := keyIn(t, cfg, 1)
	check := func(when string) {
		t.Helper()
		if a := send(t, "PUT", url[1]+"/kv/"+key, "blue", 5, 1); a.code != http.StatusNoContent {
			t.Fatalf("%s: group 1 refused a key of its own: %+v", when, a)
		}
		if a := send(t, "GET", url[1]+"/kv/"+key, ""); a.code != 200 || a.body != "blue" {
			t.Fatalf("%s: GET = %+v", when, a)
		}
		for _, other := range []shard.GroupID{2, 3} {
			for _, method := range []string{"PUT", "POST", "DELETE", "GET"} {
				a := send(t, method, url[other]+"/kv/"+key, "x", 5, 2)
				if want := fmt.Sprintf("shard %d belongs to group 1 in configuration 1", shard.Of(key)); a.code != http.StatusMisdirectedRequest ||
					a.header.Get(server.HeaderWrongGroup) != "1" || !strings.Contains(a.body, want) {
					t.Fatalf("%s: %s of a key of group 1 at group %d: %+v", when, method, other, a)
				}
			}
		}
	}
	check("at first")
	a := send(t, "GET", url[1]+"/metrics", "")
	for _, want := range []string{"applied to the key-value store.", "\nquorum_config_number 1\n", "\nquorum_shards 32\n", "\nquorum_wrong_group_total 1\n"} {
		if !strings.Contains(a.body, want) {
			t.Errorf("group 1's metrics lack %q:\n%s", want, a.body)
		}
	}
	if a := send(t, "GET", url[1]+"/configs/latest", ""); a.code != 404 {
		t.Errorf("a data group answered for the shard controller: %+v", a)
	}

	// A group keeps its configuration in its own log: it comes back without
	// the shard controller's help.
	q.Controller.StopNode(1)
	for _, g := range q.Groups {
		g.StopNode(1)
	}
	for _, g := range q.Groups {
		g.StartNode(1)
	}
	for id, g := range q.Groups {
		g.Leader()
		waitFor(t, fmt.Sprintf("group %d to have its configuration back", id), func() bool { return g.Node(1).Status().Config == 1 })
	}
	check("after a restart, without the shard controller")
}

// TestOnlyTheLeaderRefuses asks every node of a group for another group's
// key. A follower may be behind, and not know yet that the group has got the
// key's shard. So it does not refuse, but sends the client to the leader.
func TestOnlyTheLeaderRefuses(t *testing.T) {
	q := servertest.StartSharded(t, 3, 1, 2)
	admin, err := client.NewController(client.Options{Servers: q.Controller.URLs()})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := admin.Join(context.Background(), q.Join())
	if err != nil {
		t.Fatal(err)
	}
	g, key := q.Groups[1], keyIn(t, cfg, 2)
	for id := uint64(1); id <= 3; id++ {
		waitFor(t, "every node to have the configuration", func() bool { return g.Node(id).Status().Config == 1 })
	}
	// On a busy machine the leader can change at any moment. Then this tries
	// again.
	waitFor(t, "the leader to refuse, and the followers to redirect", func() bool {
		leader := g.Leader()
		for id := uint64(1); id <= 3; id++ {
			a := send(t, "GET", g.URL(id)+"/kv/"+key, "")
			refused, redirected := a.header.Get(server.HeaderWrongGroup) == "1", a.header.Get("Location") == g.URL(leader)+"/kv/"+key
			if refused != (id == leader) || redirected != (id != leader) {
				return false
			}
		}
		return true
	})
	hash := g.Node(1).Status().StateHash
	for id := uint64(2); id <= 3; id++ {
		if st := g.Node(id).Status(); st.StateHash != hash || st.Shards != 32 { // no key was ever stored
			t.Errorf("n%d: %+v, n1's hash is %s", id, st, hash)
		}
	}
}

// TestNodeOfAnotherGroupStops restarts a node with the ID of another group,
// a mistake in its start script. It must not go on: the group it now thinks
// it is owns other shards than the ones it has data for.
func TestNodeOfAnotherGroupStops(t *testing.T) {
	ctl := servertest.StartController(t, 1)
	ctl.Leader()
	if a := send(t, "POST", ctl.URL(1)+"/groups", `{"1": ["http://a:1"], "2": ["http://b:1"]}`, 1, 1); a.code != 200 {
		t.Fatal(a)
	}
	for name, snapshotEvery := range map[string]uint64{"from the log": 1000, "from a snapshot": 1} {
		t.Run(name, func(t *testing.T) {
			cfg := server.GroupConfig{
				Config: server.Config{DataDir: t.TempDir(), TickInterval: 5 * time.Millisecond, SnapshotEvery: snapshotEvery},
				Group:  1, Controllers: ctl.URLs(), PollInterval: 5 * time.Millisecond,
			}
			g, err := server.OpenGroup(cfg)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the configuration", func() bool { return g.Status().Config == 1 })
			if err := g.Close(); err != nil {
				t.Fatal(err)
			}

			cfg.Group = 2
			g, err = server.OpenGroup(cfg)
			if err == nil {
				select {
				case <-g.Done():
					err = g.Err()
				case <-time.After(10 * time.Second):
				}
				g.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "started as part of group 2, but its cluster is group 1") {
				t.Fatalf("a node with the wrong group ID stopped with %v", err)
			}

			cfg.Group = 1 // the mistake is put right
			g, err = server.OpenGroup(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Close()
			waitFor(t, "the configuration to be back", func() bool { return g.Status().Config == 1 })
		})
	}
}

func TestOpenGroupValidatesItsConfig(t *testing.T) {
	good := server.GroupConfig{Config: server.Config{DataDir: t.TempDir()}, Group: 1, Controllers: []string{"http://127.0.0.1:1"}}
	for name, tc := range map[string]struct {
		spoil func(*server.GroupConfig)
		want  string
	}{
		"no group":            {func(c *server.GroupConfig) { c.Group = shard.NoGroup }, "Group is required"},
		"no controller":       {func(c *server.GroupConfig) { c.Controllers = nil }, "shard controller"},
		"not a URL":           {func(c *server.GroupConfig) { c.Controllers = []string{"localhost:8701"} }, "not an http(s) URL"},
		"no data directory":   {func(c *server.GroupConfig) { c.DataDir = "" }, "DataDir is required"},
		"not among its peers": {func(c *server.GroupConfig) { c.Peers = map[uint64]string{2: "x", 3: "y"} }, "does not include this node"},
	} {
		cfg := good
		tc.spoil(&cfg)
		if g, err := server.OpenGroup(cfg); err == nil {
			g.Close()
			t.Errorf("%s: OpenGroup succeeded", name)
		} else if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error about %q", name, err, tc.want)
		}
	}
}

// TestWrongDataDirectory starts each kind of server on the data of another
// kind. None of them may make sense of it.
func TestWrongDataDirectory(t *testing.T) {
	ctl := servertest.StartController(t, 1)
	ctl.Leader()
	cfg := func(dir string) server.Config {
		return server.Config{DataDir: dir, TickInterval: 5 * time.Millisecond, SnapshotEvery: 1000}
	}
	open := map[string]func(dir string) (servertest.Node, error){
		"key-value store":  func(dir string) (servertest.Node, error) { return server.Open(cfg(dir)) },
		"shard controller": func(dir string) (servertest.Node, error) { return server.OpenController(cfg(dir)) },
		"data group": func(dir string) (servertest.Node, error) {
			return server.OpenGroup(server.GroupConfig{Config: cfg(dir), Group: 1, Controllers: ctl.URLs(), PollInterval: 5 * time.Millisecond})
		},
	}
	send(t, "POST", ctl.URL(1)+"/groups", `{"1": ["http://a:1"]}`, 1, 1)
	for wrote := range open {
		dir := t.TempDir()
		n, err := open[wrote](dir)
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, "a leader", func() bool { return n.Status().Role == "leader" })
		web := httptest.NewServer(n.Handler())
		switch wrote { // something that goes into its log
		case "key-value store":
			if a := send(t, "PUT", web.URL+"/kv/color", "blue"); a.code != 204 {
				t.Fatalf("setup: %+v", a)
			}
		case "shard controller":
			if a := send(t, "POST", web.URL+"/groups", `{"1": ["http://a:1"]}`, 1, 1); a.code != 200 {
				t.Fatalf("setup: %+v", a)
			}
		case "data group":
			waitFor(t, "the configuration", func() bool { return n.Status().Config == 1 })
		}
		web.Close()
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		for reads := range open {
			if reads == wrote {
				continue
			}
			n, err := open[reads](dir)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-n.Done():
				if n.Err() == nil {
					t.Errorf("a %s on the data of a %s stopped without an error", reads, wrote)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("a %s runs on the data of a %s", reads, wrote)
			}
			n.Close()
		}
	}
}
