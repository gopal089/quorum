package server_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/kv"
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

	// Without a configuration, a group serves nothing.
	if a := send(t, "PUT", url[1]+"/kv/color", "blue", 5, 1); a.code != http.StatusMisdirectedRequest ||
		a.header.Get(server.HeaderWrongGroup) != "0" || !strings.Contains(a.body, "no configuration yet") {
		t.Fatalf("a PUT before the first configuration: %+v", a)
	}
	if st := q.Groups[1].Node(1).Status(); st.Group != 1 || st.Config != 0 || st.Shards != 0 {
		t.Fatalf("status before the first configuration: %+v", st)
	}

	// Groups 1 and 2 join together. Group 3 runs, but does not join.
	cfg := send(t, "POST", ctl+"/groups", groupsJSON(t, q.Join(1, 2)), 1, 1).config(t)
	for _, id := range []shard.GroupID{1, 2} {
		waitFor(t, fmt.Sprintf("group %d to have its configuration", id), func() bool { return q.Groups[id].Node(1).Status().Config == 1 })
		if st := q.Groups[id].Node(1).Status(); st.Shards != 32 || st.Arriving != 0 || st.Leaving != 0 {
			t.Errorf("status of group %d: %+v, want 32 shards", id, st)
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
		for _, method := range []string{"PUT", "POST", "DELETE", "GET"} {
			a := send(t, method, url[2]+"/kv/"+key, "x", 5, 2)
			if want := fmt.Sprintf("shard %d belongs to group 1 in configuration 1", shard.Of(key)); a.code != http.StatusMisdirectedRequest ||
				a.header.Get(server.HeaderWrongGroup) != "1" || !strings.Contains(a.body, want) {
				t.Fatalf("%s: %s of a key of group 1 at group 2: %+v", when, method, a)
			}
			if a := send(t, method, url[3]+"/kv/"+key, "x", 5, 2); a.header.Get(server.HeaderWrongGroup) != "0" {
				t.Fatalf("%s: %s at a group that has not joined: %+v", when, method, a)
			}
		}
	}
	check("at first")
	a := send(t, "GET", url[1]+"/metrics", "")
	for _, want := range []string{"applied to the key-value store.", "\nquorum_config_number 1\n", "\nquorum_shards 32\n",
		"\nquorum_shards_arriving 0\n", "\nquorum_shards_leaving 0\n", "\nquorum_wrong_group_total 1\n"} {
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
	for _, id := range []shard.GroupID{1, 2, 3} {
		q.Groups[id].Leader()
		if id < 3 {
			waitFor(t, fmt.Sprintf("group %d to have its configuration back", id), func() bool { return q.Groups[id].Node(1).Status().Config == 1 })
		}
	}
	check("after a restart, without the shard controller")
}

// admin returns a client for the shard controller of q.
func admin(t *testing.T, q *servertest.Sharded) *client.Controller {
	t.Helper()
	c, err := client.NewController(client.Options{Servers: q.Controller.URLs(), Timeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// finished reports whether some node of each group says that the group has
// finished configuration num.
func finished(q *servertest.Sharded, num uint64, ids ...shard.GroupID) bool {
	for _, id := range ids {
		done := false
		for n := uint64(1); n <= uint64(len(q.Groups[id].URLs())); n++ {
			if node := q.Groups[id].Node(n); node != nil {
				st := node.Status()
				done = done || st.Config == num && st.Arriving+st.Leaving == 0
			}
		}
		if !done {
			return false
		}
	}
	return true
}

// TestShardsMove lets a group join and another one leave, on real servers.
// It looks at the groups directly, without the client library.
func TestShardsMove(t *testing.T) {
	ctx := context.Background()
	q := servertest.StartSharded(t, 1, 1, 2, 3)
	ctl := admin(t, q)
	one, err := ctl.Join(ctx, q.Join(1, 2))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first configuration", func() bool { return finished(q, 1, 1, 2) })
	url := func(id shard.GroupID, key string) string { return q.Groups[id].URL(1) + "/kv/" + key }
	const keys = 60
	for i := range keys {
		key := fmt.Sprintf("key%d", i)
		if a := send(t, "POST", url(one.Shards[shard.Of(key)], key), "once;", uint64(100+i), 1); a.code != 204 {
			t.Fatalf("append to %s: %+v", key, a)
		}
	}

	two, err := ctl.Join(ctx, q.Join(3))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "group 3 to have its shards", func() bool { return finished(q, 2, 1, 2, 3) })
	three, err := ctl.Leave(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "group 1 to be free to go", func() bool {
		groups, err := ctl.Groups(ctx)
		return err == nil && groups[1].SafeToStop
	})
	if st := q.Groups[1].Node(1).Status(); st.Shards != 0 || st.Leaving != 0 || st.Keys != 0 || st.Config != 3 {
		t.Errorf("the controller says that group 1 can be stopped, but its status is %+v", st)
	}
	waitFor(t, "the others to have everything", func() bool { return finished(q, 3, 2, 3) })

	moved := map[string]int{}
	for i := range keys {
		key := fmt.Sprintf("key%d", i)
		owners := []shard.GroupID{one.Shards[shard.Of(key)], two.Shards[shard.Of(key)], three.Shards[shard.Of(key)]}
		moved[fmt.Sprint(owners)]++
		now := owners[2]
		// The client never got its answer. It asks again, wherever the shard is.
		if a := send(t, "POST", url(now, key), "once;", uint64(100+i), 1); a.code != 204 || a.header.Get(server.HeaderDuplicate) != "true" {
			t.Errorf("%s: the same request at group %d: %+v, want a duplicate", key, now, a)
		}
		if a := send(t, "GET", url(now, key), ""); a.code != 200 || a.body != "once;" {
			t.Errorf("%s at group %d = %+v", key, now, a)
		}
		for id := shard.GroupID(1); id <= 3; id++ {
			if id == now {
				continue
			}
			if a := send(t, "GET", url(id, key), ""); a.header.Get(server.HeaderWrongGroup) != "3" {
				t.Errorf("%s at group %d, which does not have it: %+v", key, id, a)
			}
		}
	}
	if len(moved) < 5 {
		t.Errorf("setup: the shards only took the paths %v", moved)
	}
}

// TestGroupThatIsDownBlocksNobody adds a group whose nodes are not running.
// Its shards stay where they are, and keep working, until it is there.
func TestGroupThatIsDownBlocksNobody(t *testing.T) {
	ctx := context.Background()
	q := servertest.StartSharded(t, 1, 1, 2, 3)
	ctl := admin(t, q)
	one, err := ctl.Join(ctx, q.Join(1, 2))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first configuration", func() bool { return finished(q, 1, 1, 2) })
	q.Groups[3].StopNode(1)
	two, err := ctl.Join(ctx, q.Join(3))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "group 1 to know about it", func() bool { return q.Groups[1].Node(1).Status().Config == 2 })
	key := ""
	for i := 0; key == "" || one.Shards[shard.Of(key)] != 1 || two.Shards[shard.Of(key)] != 3; i++ {
		key = fmt.Sprintf("key%d", i)
	}
	for i := range 20 {
		if a := send(t, "POST", q.Groups[1].URL(1)+"/kv/"+key, "x", 5, uint64(i+1)); a.code != 204 {
			t.Fatalf("a shard that waits for group 3 does not work: %+v", a)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := q.Groups[1].Node(1).Status(); st.Shards != 32 || st.Leaving == 0 {
		t.Errorf("group 1 while group 3 is down: %+v, want 32 shards, some of them leaving", st)
	}
	q.Groups[3].StartNode(1)
	waitFor(t, "the shards to move", func() bool { return finished(q, 2, 1, 2, 3) })
	if a := send(t, "GET", q.Groups[3].URL(1)+"/kv/"+key, ""); a.body != strings.Repeat("x", 20) {
		t.Errorf("%s at group 3 = %+v", key, a)
	}
}

// TestLargeShardMoves hands over a shard that takes many pieces.
func TestLargeShardMoves(t *testing.T) {
	ctx := context.Background()
	q := servertest.StartSharded(t, 1, 1, 2)
	ctl := admin(t, q)
	one, err := ctl.Join(ctx, q.Join(1))
	if err != nil {
		t.Fatal(err)
	}
	two, err := one.Join(q.Join(2))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first configuration", func() bool { return finished(q, 1, 1) })
	i := slices.Index(two.Shards[:], 2)
	want := make(map[string]string)
	for n := 0; len(want) < 4; n++ {
		key := fmt.Sprintf("key%d", n)
		if shard.Of(key) != i {
			continue
		}
		want[key] = strings.Repeat(key, 900_000/len(key))
		if a := send(t, "PUT", q.Groups[1].URL(1)+"/kv/"+key, want[key]); a.code != 204 {
			t.Fatal(a)
		}
	}
	before := q.Groups[2].Node(1).Status().LastIndex
	if _, err := ctl.Join(ctx, q.Join(2)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the shard to move", func() bool { return finished(q, 2, 1, 2) })
	for key, value := range want {
		if a := send(t, "GET", q.Groups[2].URL(1)+"/kv/"+key, ""); a.code != 200 || a.body != value {
			t.Errorf("%s: %d, %d bytes, want %d", key, a.code, len(a.body), len(value))
		}
	}
	// 3.6 MB in pieces of 256 KiB, and at least one piece for each of the
	// other shards.
	if n := q.Groups[2].Node(1).Status().LastIndex - before; n < 32+13 {
		t.Errorf("the new owner's log has only %d new entries", n)
	}
}

// TestPieceAPI sends pieces of shards by hand.
func TestPieceAPI(t *testing.T) {
	ctx := context.Background()
	q := servertest.StartSharded(t, 3, 1, 2)
	cfg, err := admin(t, q).Join(ctx, q.Join(1, 2))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first configuration", func() bool { return finished(q, 1, 1, 2) })
	g := q.Groups[1]
	const good = "/shards/3?config=2&from=2&to=1&sum=5&total=10&offset=0"
	waitFor(t, "the leader to answer, and the followers to redirect", func() bool {
		leader := g.Leader()
		for id := uint64(1); id <= 3; id++ {
			a := send(t, "PUT", g.URL(id)+good, "abc")
			if id == leader && (a.code != 200 || !strings.Contains(a.body, `"config": 1`) || !strings.Contains(a.body, `"done": false`)) {
				return false
			}
			if id != leader && a.header.Get("Location") != g.URL(leader)+good {
				return false
			}
		}
		return true
	})
	for name, tc := range map[string]struct {
		path, body string
		code       int
		want       string
	}{
		"not a shard":      {"/shards/x?config=2&from=2&to=1&sum=5&total=10&offset=0", "abc", 400, "the shard must be a number"},
		"shard 64":         {"/shards/64?config=2&from=2&to=1&sum=5&total=10&offset=0", "abc", 400, "there is no shard 64"},
		"no configuration": {"/shards/3?from=2&to=1&sum=5&total=10&offset=0", "abc", 400, "config must be a number"},
		"does not fit":     {"/shards/3?config=2&from=2&to=1&sum=5&total=10&offset=9", "abc", 400, "does not fit"},
		"for group 2":      {"/shards/3?config=2&from=1&to=2&sum=5&total=10&offset=0", "abc", 409, "it is for group 2, and this is group 1"},
		"long ago":         {"/shards/3?config=2&from=2&to=1&sum=5&total=10&offset=0", "", 200, `"next": 0`},
	} {
		waitFor(t, name, func() bool { // the leader may change at any moment
			a := send(t, "PUT", g.URL(g.Leader())+tc.path, tc.body)
			if a.code == tc.code && !strings.Contains(a.body, tc.want) {
				t.Fatalf("%s: %+v, want %q", name, a, tc.want)
			}
			return a.code == tc.code
		})
	}
	if a := send(t, "GET", g.URL(g.Leader())+"/kv/"+keyIn(t, cfg, 1), ""); a.code != 404 && a.code != 307 && a.code != 503 {
		t.Errorf("a key of group 1 after all this: %+v", a)
	}
}

// TestGroupThatHasLostItsData starts a group again on empty disks, although
// it had shards. It must not serve them as if they had always been empty.
func TestGroupThatHasLostItsData(t *testing.T) {
	ctx := context.Background()
	q := servertest.StartSharded(t, 1, 1)
	ctl := admin(t, q)
	cfg, err := ctl.Join(ctx, q.Join(1))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "group 1 to report", func() bool {
		groups, err := ctl.Groups(ctx)
		return err == nil && groups[1].Finished == 1
	})
	logs := new(lockedBuffer)
	g, err := server.OpenGroup(server.GroupConfig{
		Config: server.Config{DataDir: t.TempDir(), TickInterval: 5 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(logs, nil))},
		Group:  1, Controllers: q.Controller.URLs(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	waitFor(t, "the group to say what is wrong", func() bool { return strings.Contains(logs.String(), "is its data lost?") })
	var wrong *group.WrongGroupError
	if _, err := g.Do(ctx, kv.Command{Op: kv.OpGet, Key: keyIn(t, cfg, 1)}); !errors.As(err, &wrong) {
		t.Errorf("a group without its data answered a GET: %v", err)
	}
	if n := strings.Count(logs.String(), "is its data lost?"); n > 3 {
		t.Errorf("it said so %d times", n)
	}
}

// lockedBuffer is a buffer that a logger can write to while a test reads.
type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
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
	for name, snapshotEvery := range map[string]uint64{"from the log": 1000, "from a snapshot": 1} {
		t.Run(name, func(t *testing.T) {
			ctl := servertest.StartController(t, 1)
			ctl.Leader()
			if a := send(t, "POST", ctl.URL(1)+"/groups", `{"1": ["http://a:1"], "2": ["http://b:1"]}`, 1, 1); a.code != 200 {
				t.Fatal(a)
			}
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
		"pieces too large":    {func(c *server.GroupConfig) { c.PieceSize = 2 << 20 }, "at most 1048576 is possible"},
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
