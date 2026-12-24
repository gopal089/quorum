//go:build unix

package main

import (
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server"
	"github.com/gopal089/quorum/shard"
)

// TestShardedProcesses runs a whole sharded Quorum as nine processes: a
// shard controller and two data groups, of three nodes each. While clients
// write to both groups, the leader of every one of the three clusters is
// killed with SIGKILL, and a third group joins that does not even run. In
// the end every acknowledged write must be there exactly once, in the group
// that owns its key.
func TestShardedProcesses(t *testing.T) {
	controller := startCluster(t, 3, "-controller")
	controllers := controller.servers()
	groups := make(map[shard.GroupID]*procCluster)
	join := make(map[shard.GroupID][]string)
	for id := shard.GroupID(1); id <= 2; id++ {
		groups[id] = startCluster(t, 3, "-group", fmt.Sprint(id), "-controllers", strings.Join(controllers, ","))
		join[id] = groups[id].servers()
	}
	admin, err := client.NewController(client.Options{Servers: controllers})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := admin.Join(bg, join)
	if err != nil || !maps.Equal(cfg.Owned(), map[shard.GroupID]int{1: 32, 2: 32}) {
		t.Fatalf("Join of two groups: %v, %v\n%s", cfg, err, controller.logs())
	}
	newClient := func() *client.Sharded {
		c, err := client.NewSharded(client.Options{Servers: controllers, Timeout: 20 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	// Each writer appends to keys of its own, in turn: some of them in one
	// group, some in the other.
	const writers, keysEach = 3, 4
	type progress struct {
		acked     []int
		attempted int
	}
	var (
		done  [writers][keysEach]progress
		total atomic.Int64
		stop  atomic.Bool
		wg    sync.WaitGroup
	)
	keyOf := func(w, k int) string { return fmt.Sprintf("writer%d/key%d", w, k) }
	used := make(map[shard.GroupID]int)
	for w := range writers {
		for k := range keysEach {
			used[cfg.Shards[shard.Of(keyOf(w, k))]]++
		}
		c := newClient()
		wg.Go(func() {
			for i := 0; !stop.Load(); i++ {
				p := &done[w][i%keysEach]
				p.attempted++
				n := i / keysEach
				if err := c.Append(bg, keyOf(w, i%keysEach), []byte(fmt.Sprintf("%d;", n))); err != nil {
					t.Errorf("writer %d, append %d: %v", w, i, err)
					return
				}
				p.acked = append(p.acked, n)
				total.Add(1)
			}
		})
	}
	if used[1] == 0 || used[2] == 0 {
		t.Fatalf("setup: the keys are in groups %v", used)
	}
	waitCount := func(more int64) {
		n := total.Load() + more
		for deadline := time.Now().Add(30 * time.Second); total.Load() < n && time.Now().Before(deadline); {
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitCount(40)
	killed := make(map[*procCluster]int)
	for _, c := range []*procCluster{groups[1], controller, groups[2]} {
		killed[c] = c.leader()
		c.kill(killed[c])
		waitCount(40)
	}
	newest, err := admin.Join(bg, map[shard.GroupID][]string{3: {"http://127.0.0.1:1"}})
	if err != nil || newest.Num != 2 {
		t.Fatalf("Join of a third group: %v, %v", newest, err)
	}
	waitCount(40)
	stop.Store(true)
	wg.Wait()
	for c, id := range killed {
		c.start(id)
	}
	if t.Failed() {
		t.Fatalf("writes failed around the kills\n%s%s%s", controller.logs(), groups[1].logs(), groups[2].logs())
	}

	reader := newClient() // knows nothing but where the controller is
	for w := range writers {
		for k := range keysEach {
			v, _, err := reader.Get(bg, keyOf(w, k))
			if err != nil {
				t.Fatal(err)
			}
			checkAppends(t, keyOf(w, k), string(v), done[w][k].acked, done[w][k].attempted)
		}
	}
	for id, g := range groups {
		g.waitConverged(20 * time.Second)
		for _, st := range g.client(time.Second).Status(bg) {
			if st.Keys != used[id] || st.Group != uint64(id) || st.Config != 1 {
				t.Errorf("group %d: %+v, want %d keys and configuration 1", id, st, used[id])
			}
		}
	}
	// The groups refuse each other's keys.
	key := keyOf(0, 0)
	other := groups[3-cfg.Shards[shard.Of(key)]]
	if resp, err := http.Get(other.servers()[0] + "/kv/" + strings.ReplaceAll(key, "/", "%2F")); err != nil {
		t.Error(err)
	} else if resp.Body.Close(); resp.StatusCode != http.StatusMisdirectedRequest || resp.Header.Get(server.HeaderWrongGroup) != "1" {
		t.Errorf("a key of the other group: %s, %v", resp.Status, resp.Header)
	}
	t.Logf("%d appends acknowledged while the leaders of all three clusters were killed; every one present exactly once", total.Load())
}
