//go:build unix

package main

import (
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server"
	"github.com/gopal089/quorum/shard"
)

// TestShardedProcesses runs a whole sharded Quorum as twelve processes: a
// shard controller and three data groups, of three nodes each. While clients
// write without a break,
//
//   - group 3 joins, and just as shards are moving to it, the leaders of the
//     controller, of an old owner and of the new owner are killed with
//     SIGKILL;
//   - group 1 leaves and, once the controller says that it is safe, all of
//     its nodes are killed for good and their disks are thrown away;
//   - group 1 comes back, with new nodes on empty disks.
//
// In the end every acknowledged write must be there exactly once, in the
// group that owns its key.
func TestShardedProcesses(t *testing.T) {
	controller := startCluster(t, 3, "-controller")
	controllers := controller.servers()
	groups := make(map[shard.GroupID]*procCluster)
	servers := make(map[shard.GroupID][]string)
	for id := shard.GroupID(1); id <= 3; id++ {
		groups[id] = startCluster(t, 3, "-group", fmt.Sprint(id), "-controllers", strings.Join(controllers, ","))
		servers[id] = groups[id].servers()
	}
	logs := func() string {
		out := controller.logs()
		for _, id := range slices.Sorted(maps.Keys(groups)) {
			out += fmt.Sprintf("====== group %d\n%s", id, groups[id].logs())
		}
		return out
	}
	admin, err := client.NewController(client.Options{Servers: controllers, Timeout: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	join := func(ids ...shard.GroupID) shard.Config {
		t.Helper()
		add := make(map[shard.GroupID][]string)
		for _, id := range ids {
			add[id] = servers[id]
		}
		cfg, err := admin.Join(bg, add)
		if err != nil {
			t.Fatalf("Join %v: %v\n%s", ids, err, logs())
		}
		return cfg
	}
	// until waits until the shard controller's records are as they should be.
	until := func(what string, cond func(map[shard.GroupID]shard.Progress) bool) {
		t.Helper()
		var last map[shard.GroupID]shard.Progress
		for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			var err error
			if last, err = admin.Groups(bg); err == nil && cond(last) {
				return
			}
		}
		t.Fatalf("waited 60s for %s: %+v\n%s", what, last, logs())
	}
	finished := func(cfg shard.Config) func(map[shard.GroupID]shard.Progress) bool {
		return func(p map[shard.GroupID]shard.Progress) bool {
			for id := range cfg.Groups {
				if p[id].Finished < cfg.Num {
					return false
				}
			}
			return true
		}
	}

	first := join(1, 2)

	// Each writer appends to keys of its own, in turn.
	const writers, keysEach = 3, 8
	type progress struct {
		acked     []int
		attempted int
	}
	var (
		done    [writers][keysEach]progress
		slowest [writers]time.Duration
		total   atomic.Int64
		stop    atomic.Bool
		wg      sync.WaitGroup
	)
	keyOf := func(w, k int) string { return fmt.Sprintf("writer%d/key%d", w, k) }
	for w := range writers {
		c, err := client.NewSharded(client.Options{Servers: controllers, Timeout: 40 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			for i := 0; !stop.Load(); i++ {
				p := &done[w][i%keysEach]
				p.attempted++
				n := i / keysEach
				start := time.Now()
				if err := c.Append(bg, keyOf(w, i%keysEach), []byte(fmt.Sprintf("%d;", n))); err != nil {
					t.Errorf("writer %d, append %d: %v", w, i, err)
					return
				}
				slowest[w] = max(slowest[w], time.Since(start))
				p.acked = append(p.acked, n)
				total.Add(1)
			}
		})
	}
	waitCount := func(more int64) {
		n := total.Load() + more
		for deadline := time.Now().Add(30 * time.Second); total.Load() < n && time.Now().Before(deadline); {
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitCount(40)

	leaders := map[*procCluster]int{controller: controller.leader(), groups[1]: groups[1].leader(), groups[3]: groups[3].leader()}
	second := join(3)
	for _, c := range []*procCluster{groups[1], groups[3], controller} {
		time.Sleep(50 * time.Millisecond) // so that they die at different moments of the move
		c.kill(leaders[c])
	}
	until("group 3 to get its shards", finished(second))
	waitCount(40)
	for c, id := range leaders {
		c.start(id)
	}

	third, err := admin.Leave(bg, 1)
	if err != nil {
		t.Fatal(err)
	}
	until("group 1 to be free to go", func(p map[shard.GroupID]shard.Progress) bool { return p[1].SafeToStop })
	for id := 1; id <= 3; id++ {
		groups[1].kill(id)
		if err := os.RemoveAll(groups[1].dirs[id-1]); err != nil {
			t.Fatal(err)
		}
	}
	waitCount(40)
	until("the others to have everything", finished(third))

	for id := 1; id <= 3; id++ {
		groups[1].start(id)
	}
	last := join(1)
	until("group 1 to be back", finished(last))
	waitCount(40)
	stop.Store(true)
	wg.Wait()
	if t.Failed() {
		t.Fatalf("writes failed along the way\n%s", logs())
	}

	reader, err := client.NewSharded(client.Options{Servers: controllers, Timeout: 20 * time.Second}) // knows nothing but where the controller is
	if err != nil {
		t.Fatal(err)
	}
	owned := make(map[shard.GroupID]int)
	paths := make(map[string]bool)
	for w := range writers {
		for k := range keysEach {
			key := keyOf(w, k)
			i := shard.Of(key)
			owned[last.Shards[i]]++
			paths[fmt.Sprint(first.Shards[i], second.Shards[i], third.Shards[i], last.Shards[i])] = true
			v, _, err := reader.Get(bg, key)
			if err != nil {
				t.Fatal(err)
			}
			checkAppends(t, key, string(v), done[w][k].acked, done[w][k].attempted)
		}
	}
	if len(paths) < 4 {
		t.Errorf("setup: the keys only took the paths %v", slices.Collect(maps.Keys(paths)))
	}
	for id, g := range groups {
		g.waitConverged(20 * time.Second)
		for _, st := range g.client(time.Second).Status(bg) {
			if st.Keys != owned[id] || st.Group != uint64(id) || st.Config != last.Num || st.Shards != last.Owned()[id] || st.Arriving+st.Leaving != 0 {
				t.Errorf("group %d: %+v, want %d keys and configuration %d", id, st, owned[id], last.Num)
			}
		}
	}
	// The groups refuse each other's keys.
	key := keyOf(0, 0)
	for id, g := range groups {
		resp, err := http.Get(g.servers()[0] + "/kv/" + strings.ReplaceAll(key, "/", "%2F"))
		if err != nil {
			t.Error(err)
			continue
		}
		resp.Body.Close()
		if refused := resp.StatusCode == http.StatusMisdirectedRequest && resp.Header.Get(server.HeaderWrongGroup) == fmt.Sprint(last.Num); refused != (id != last.Shards[shard.Of(key)]) {
			t.Errorf("%s at group %d: %s, %v", key, id, resp.Status, resp.Header)
		}
	}
	t.Logf("%d appends acknowledged while shards moved three times and leaders were killed; every one present exactly once. The slowest took %v",
		total.Load(), slices.Max(slowest[:]).Round(time.Millisecond))
}
