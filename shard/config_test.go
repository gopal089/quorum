package shard

import (
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// servers returns three made-up addresses for a group.
func servers(id GroupID) []string {
	return []string{fmt.Sprintf("g%d-a:7000", id), fmt.Sprintf("g%d-b:7000", id), fmt.Sprintf("g%d-c:7000", id)}
}

// groups returns the given groups with their made-up servers.
func groups(ids ...GroupID) map[GroupID][]string {
	out := make(map[GroupID][]string)
	for _, id := range ids {
		out[id] = servers(id)
	}
	return out
}

func first() Config { return Config{Groups: map[GroupID][]string{}} }

func mustJoin(t *testing.T, c Config, ids ...GroupID) Config {
	t.Helper()
	next, err := c.Join(groups(ids...))
	if err != nil {
		t.Fatalf("join %v: %v", ids, err)
	}
	return next
}

func mustLeave(t *testing.T, c Config, id GroupID) Config {
	t.Helper()
	next, err := c.Leave(id)
	if err != nil {
		t.Fatalf("leave %d: %v", id, err)
	}
	return next
}

// moved lists the shards whose owner differs between a and b.
func moved(a, b Config) []int {
	var out []int
	for i := range a.Shards {
		if a.Shards[i] != b.Shards[i] {
			out = append(out, i)
		}
	}
	return out
}

func TestJoinAndLeave(t *testing.T) {
	c := first()
	for i, step := range []struct {
		join, leave GroupID
		moves       int
		owned       map[GroupID]int
	}{
		{join: 1, moves: 64, owned: map[GroupID]int{1: 64}},
		{join: 2, moves: 32, owned: map[GroupID]int{1: 32, 2: 32}},
		{join: 3, moves: 21, owned: map[GroupID]int{1: 22, 2: 21, 3: 21}},
		{join: 4, moves: 16, owned: map[GroupID]int{1: 16, 2: 16, 3: 16, 4: 16}},
		{leave: 2, moves: 16, owned: map[GroupID]int{1: 22, 3: 21, 4: 21}},
		{join: 2, moves: 16, owned: map[GroupID]int{1: 16, 2: 16, 3: 16, 4: 16}},
		{leave: 1, moves: 16, owned: map[GroupID]int{2: 22, 3: 21, 4: 21}},
		{leave: 3, moves: 21, owned: map[GroupID]int{2: 32, 4: 32}},
		{leave: 4, moves: 32, owned: map[GroupID]int{2: 64}},
		{join: 9, moves: 32, owned: map[GroupID]int{2: 32, 9: 32}},
		{leave: 2, moves: 32, owned: map[GroupID]int{9: 64}},
	} {
		var next Config
		if step.join != NoGroup {
			next = mustJoin(t, c, step.join)
		} else {
			next = mustLeave(t, c, step.leave)
		}
		if err := CheckChange(c, next); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if next.Num != uint64(i+1) || !maps.Equal(next.Owned(), step.owned) || len(moved(c, next)) != step.moves {
			t.Fatalf("step %d: %v after moving %d shards; want configuration %d, shards per group %v, %d moved",
				i, next, len(moved(c, next)), i+1, step.owned, step.moves)
		}
		c = next
	}
}

// TestJoinSeveralGroups adds groups together: they come with one new
// configuration, and it is as even and as cheap as adding one.
func TestJoinSeveralGroups(t *testing.T) {
	c := first()
	for i, step := range []struct {
		join  []GroupID
		moves int
		owned map[GroupID]int
	}{
		{[]GroupID{1, 2}, 64, map[GroupID]int{1: 32, 2: 32}},
		{[]GroupID{7, 3, 5}, 38, map[GroupID]int{1: 13, 2: 13, 3: 13, 5: 13, 7: 12}},
		{[]GroupID{4, 6, 8}, 24, map[GroupID]int{1: 8, 2: 8, 3: 8, 4: 8, 5: 8, 6: 8, 7: 8, 8: 8}},
	} {
		next := mustJoin(t, c, step.join...)
		if err := CheckChange(c, next); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if next.Num != uint64(i+1) || !maps.Equal(next.Owned(), step.owned) || len(moved(c, next)) != step.moves {
			t.Fatalf("step %d: %v after moving %d shards; want configuration %d, shards per group %v, %d moved",
				i, next, len(moved(c, next)), i+1, step.owned, step.moves)
		}
		c = next
	}
	// One by one, the same groups end up with as many shards, but shards
	// move several times on the way.
	oneByOne, total := first(), 0
	for id := GroupID(1); id <= 8; id++ {
		next := mustJoin(t, oneByOne, id)
		total += len(moved(oneByOne, next))
		oneByOne = next
	}
	if !maps.Equal(oneByOne.Owned(), c.Owned()) || total <= 64+38+24 {
		t.Errorf("one by one: %v after %d moves", oneByOne, total)
	}
}

func TestJoinAndLeaveRefuse(t *testing.T) {
	c := mustJoin(t, first(), 1, 2)
	before := c.Clone()
	stolen := append(servers(3), servers(2)[1])
	for name, tc := range map[string]struct {
		do   func() (Config, error)
		want error
		text string
	}{
		"join again":        {func() (Config, error) { return c.Join(groups(1)) }, ErrGroupExists, "group 1, in configuration 1"},
		"join, new servers": {func() (Config, error) { return c.Join(map[GroupID][]string{1: servers(5)}) }, ErrGroupExists, "group 1"},
		"join, one is new":  {func() (Config, error) { return c.Join(groups(3, 2)) }, ErrGroupExists, "group 2"},
		"join, server in use": {func() (Config, error) { return c.Join(map[GroupID][]string{3: stolen}) }, ErrServerInUse,
			"g2-b:7000 is in group 2, in configuration 1"},
		"join, second one steals": {func() (Config, error) { return c.Join(map[GroupID][]string{3: servers(3), 4: servers(1)}) }, ErrServerInUse,
			"g1-a:7000 is in group 1"},
		"join, server in both": {func() (Config, error) { return c.Join(map[GroupID][]string{3: servers(3), 4: servers(3)}) }, ErrInvalidCommand,
			`server "g3-a:7000" is listed in two groups, 3 and 4`},
		"leave twice":      {func() (Config, error) { return c.Leave(3) }, ErrUnknownGroup, "group 3, in configuration 1"},
		"leave nobody":     {func() (Config, error) { return c.Leave(NoGroup) }, ErrUnknownGroup, "group 0"},
		"join as nobody":   {func() (Config, error) { return c.Join(groups(3, NoGroup)) }, ErrInvalidCommand, "group ID 0 is reserved"},
		"join, no servers": {func() (Config, error) { return c.Join(map[GroupID][]string{3: nil}) }, ErrInvalidCommand, "1 to 99 servers"},
	} {
		if _, err := tc.do(); !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.text) {
			t.Errorf("%s: %v, want %v with %q", name, err, tc.want, tc.text)
		}
	}
	if !c.Equal(before) {
		t.Error("a refused change modified the configuration")
	}
	// Once group 2 has left, its servers are free for another group.
	alone := mustLeave(t, c, 2)
	if _, err := alone.Join(map[GroupID][]string{3: stolen}); err != nil {
		t.Errorf("a server whose group has left: %v", err)
	}
	// Nobody could take the shards of the last group.
	if _, err := alone.Leave(1); !errors.Is(err, ErrLastGroup) || !strings.Contains(err.Error(), "group 1, in configuration 2") {
		t.Errorf("the last group left: %v, want ErrLastGroup", err)
	}
	if _, err := alone.Leave(2); !errors.Is(err, ErrUnknownGroup) {
		t.Errorf("a group that is gone left again: %v, want ErrUnknownGroup", err)
	}
}

// TestOnlyWhatMustMoveMoves checks what CheckChange's count of moves means
// in practice, for clusters of 1 to 70 groups (more than there are shards):
// a joining group gets its share and nothing else moves, and when a group
// leaves only its own shards move.
func TestOnlyWhatMustMoveMoves(t *testing.T) {
	c := first()
	for id := GroupID(1); id <= 70; id++ {
		next := mustJoin(t, c, id)
		if err := CheckChange(c, next); err != nil {
			t.Fatal(err)
		}
		m := moved(c, next)
		if want := Count / int(id); len(m) != want {
			t.Fatalf("group %d joined: %d shards moved, want %d", id, len(m), want)
		}
		for _, s := range m {
			if next.Shards[s] != id {
				t.Fatalf("group %d joined, but shard %d moved from group %d to group %d", id, s, c.Shards[s], next.Shards[s])
			}
		}
		c = next
	}
	rng := rand.New(rand.NewPCG(1, 1))
	for len(c.Groups) > 1 {
		ids := byID(c.Groups)
		id := ids[rng.IntN(len(ids))]
		next := mustLeave(t, c, id)
		if err := CheckChange(c, next); err != nil {
			t.Fatal(err)
		}
		for _, s := range moved(c, next) {
			if c.Shards[s] != id {
				t.Fatalf("group %d left, but shard %d moved from group %d to group %d", id, s, c.Shards[s], next.Shards[s])
			}
		}
		c = next
	}
}

// TestRebalanceAnyStart runs rebalance on ownerships it would never make
// itself, such as one group owning almost everything, and compares the
// number of moves with the best of all possible even spreads, found by
// trying each choice of groups to get one more shard than the others.
func TestRebalanceAnyStart(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 7))
	for range 3000 {
		var owners [Count]GroupID
		skew := 1 + rng.IntN(12)
		for i := range owners {
			owners[i] = GroupID(min(rng.IntN(12), rng.IntN(skew+1))) // 0 is NoGroup
		}
		groups := map[GroupID][]string{}
		for range 1 + rng.IntN(9) {
			groups[GroupID(1+rng.IntN(12))] = nil
		}
		ids := byID(groups)
		got := rebalance(owners, ids)

		owned := map[GroupID]int{}
		for _, g := range got {
			owned[g]++
		}
		share, extra := Count/len(ids), Count%len(ids)
		bigger := 0
		for _, g := range ids {
			if owned[g] == share+1 {
				bigger++
			} else if owned[g] != share {
				t.Fatalf("groups %v: group %d owns %d shards, want %d or %d", ids, g, owned[g], share, share+1)
			}
			delete(owned, g)
		}
		if bigger != extra || len(owned) != 0 {
			t.Fatalf("groups %v: %d of them own one more, want %d; shards left with others: %v", ids, bigger, extra, owned)
		}

		had := map[GroupID]int{}
		for _, g := range owners {
			had[g]++
		}
		most := 0 // shards that can stay, at best
		for chosen := range uint(1) << len(ids) {
			if bits.OnesCount(chosen) != extra {
				continue
			}
			stay := 0
			for i, g := range ids {
				stay += min(had[g], share+int(chosen>>i&1))
			}
			most = max(most, stay)
		}
		moves := 0
		for i := range got {
			if got[i] != owners[i] {
				moves++
			}
		}
		if moves != Count-most {
			t.Fatalf("groups %v, owning %v: moved %d shards, but %d is enough", ids, had, moves, Count-most)
		}
	}
}

// randomChanges makes a chain of up to n configurations by random joins and
// leaves of up to 100 groups, one at a time, and calls visit with each one
// and the one before it.
func randomChanges(t *testing.T, seed uint64, n int, visit func(prev, next Config)) Config {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 99))
	groups := 2 + rng.IntN(99)
	c := first()
	for range n {
		id := GroupID(1 + rng.IntN(groups))
		var next Config
		if _, ok := c.Groups[id]; !ok {
			next = mustJoin(t, c, id)
		} else if len(c.Groups) > 1 {
			next = mustLeave(t, c, id)
		} else {
			continue
		}
		visit(c, next)
		c = next
	}
	return c
}

func TestRandomChanges(t *testing.T) {
	for seed := range uint64(200) {
		randomChanges(t, seed, 100, func(prev, next Config) {
			if err := CheckChange(prev, next); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			if err := next.Validate(); err != nil {
				t.Fatalf("seed %d: configuration %d: %v", seed, next.Num, err)
			}
		})
	}
}

// TestRandomJoinsOfSeveralGroups is TestRandomChanges with up to six groups
// in each join.
func TestRandomJoinsOfSeveralGroups(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 11))
	for range 200 {
		c := first()
		for range 40 {
			var next Config
			if ids := byID(c.Groups); len(ids) > 1 && rng.IntN(3) == 0 {
				next = mustLeave(t, c, ids[rng.IntN(len(ids))])
			} else {
				var add []GroupID
				for range 1 + rng.IntN(6) {
					if id := GroupID(1 + rng.IntN(90)); c.Groups[id] == nil && !slices.Contains(add, id) {
						add = append(add, id)
					}
				}
				if len(add) == 0 {
					continue
				}
				next = mustJoin(t, c, add...)
			}
			if err := CheckChange(c, next); err != nil {
				t.Fatal(err)
			}
			// Nothing moves between two groups that were there before.
			for _, s := range moved(c, next) {
				_, hadOwner := next.Groups[c.Shards[s]]
				_, wasThere := c.Groups[next.Shards[s]]
				if hadOwner && wasThere {
					t.Fatalf("shard %d moved from group %d to group %d, though both were there before and still are", s, c.Shards[s], next.Shards[s])
				}
			}
			c = next
		}
	}
}

// TestInUseIsTheFirstWithGroups tries everything that can be done to a new
// history: whatever makes the first change, configuration InUse has groups,
// and nothing before it has.
func TestInUseIsTheFirstWithGroups(t *testing.T) {
	h := NewHistory()
	if len(h) != int(InUse) || len(h[0].Groups) != 0 {
		t.Fatalf("a new history has %d configurations, the last with %d groups", len(h), len(h[0].Groups))
	}
	for _, cmd := range []Command{leave(1, 1, 1), leave(1, 1, 2), {Op: OpJoin, ClientID: 1, Seq: 1}} {
		if _, err := h.Answer(cmd); err == nil {
			t.Errorf("%v changed configuration 0", cmd)
		}
	}
	next, err := h.Answer(join(1, 1, 5, 9))
	if err != nil || next.Num != InUse || len(next.Groups) != 2 {
		t.Fatalf("the first JOIN made %v, %v; want configuration %d with 2 groups", next, err, InUse)
	}
}

// TestSameChangesSameConfigurations makes the same changes many times and
// expects the same configurations each time. Go walks maps in a new random
// order every time, so code that depends on that order fails here, as it
// would make the nodes of a cluster disagree.
func TestSameChangesSameConfigurations(t *testing.T) {
	want := randomChanges(t, 5, 200, func(Config, Config) {})
	for range 50 {
		if got := randomChanges(t, 5, 200, func(Config, Config) {}); !got.Equal(want) {
			t.Fatalf("the same changes led to two different configurations:\n%v\n%v", got, want)
		}
	}
}

// TestRebalancingIsPinned pins what 2,000 random changes lead to. While a
// cluster is being upgraded, old and new nodes apply the same log, so they
// must compute the same configurations. If this test fails, the change you
// made to rebalance would make them disagree.
func TestRebalancingIsPinned(t *testing.T) {
	h := fnv.New64a()
	for seed := range uint64(20) {
		randomChanges(t, seed, 100, func(_, next Config) { h.Write(appendConfig(nil, next)) })
	}
	if got, want := h.Sum64(), uint64(0x392036f403e1c677); got != want {
		t.Fatalf("the configurations' fingerprint is %#x, want %#x", got, want)
	}
}

// TestConfigsShareNoMemory changes one configuration's groups and expects
// the ones before and after it to stay as they were.
func TestConfigsShareNoMemory(t *testing.T) {
	list := servers(2)
	c1 := mustJoin(t, first(), 1)
	c2, err := c1.Join(map[GroupID][]string{2: list})
	if err != nil {
		t.Fatal(err)
	}
	c3 := mustLeave(t, c2, 1)
	want1, want3 := c1.Clone(), c3.Clone()
	want2 := c2.Clone()

	list[0] = "changed by the caller"
	if !c2.Equal(want2) {
		t.Error("Join kept the caller's slice")
	}
	c2.Groups[1][0] = "changed"
	c2.Groups[2][0] = "changed"
	c2.Groups[3] = servers(3)
	c2.Shards[0] = 3
	if !c1.Equal(want1) || !c3.Equal(want3) {
		t.Error("changing one configuration changed another")
	}
}

func TestEqual(t *testing.T) {
	c := mustJoin(t, mustJoin(t, first(), 1), 2)
	if !c.Equal(c.Clone()) {
		t.Fatal("a clone is not equal")
	}
	for name, change := range map[string]func(*Config){
		"number":  func(d *Config) { d.Num++ },
		"owner":   func(d *Config) { d.Shards[5] = 9 },
		"group":   func(d *Config) { delete(d.Groups, 2) },
		"servers": func(d *Config) { d.Groups[2][1] = "elsewhere" },
	} {
		d := c.Clone()
		change(&d)
		if c.Equal(d) || d.Equal(c) {
			t.Errorf("equal despite a different %s", name)
		}
	}
}

func TestConfigString(t *testing.T) {
	c := mustJoin(t, mustJoin(t, mustJoin(t, first(), 1), 5), 2)
	if got, want := c.String(), "configuration 3 (shards per group: g1 22, g2 21, g5 21)"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
	if got, want := first().String(), "configuration 0 (no groups)"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

// TestCheckChangeCatchesMistakes breaks each rule once: a judge that lets
// mistakes pass proves nothing.
func TestCheckChangeCatchesMistakes(t *testing.T) {
	prev := mustJoin(t, mustJoin(t, mustJoin(t, first(), 1), 2), 3)
	good := mustJoin(t, prev, 4)
	if err := CheckChange(prev, good); err != nil {
		t.Fatal(err)
	}
	ownedBy := func(c Config, g GroupID) int { return slices.Index(c.Shards[:], g) }
	for name, tc := range map[string]struct {
		change func(*Config)
		want   string
	}{
		"number skipped":   {func(c *Config) { c.Num++ }, "follows"},
		"joined and left":  {func(c *Config) { delete(c.Groups, 1) }, "groups [4] joined and groups [1] left"},
		"nothing changed":  {func(c *Config) { delete(c.Groups, 4) }, "groups [] joined and groups [] left"},
		"server in two":    {func(c *Config) { c.Groups[4][2] = c.Groups[2][0] }, `server "g2-a:7000" is in groups 2 and 4`},
		"servers changed":  {func(c *Config) { c.Groups[1][0] = "x" }, "servers of group 1 changed"},
		"shard for nobody": {func(c *Config) { c.Shards[3] = NoGroup }, "shard 3 is owned by group 0"},
		"unknown owner":    {func(c *Config) { c.Shards[3] = 77 }, "shard 3 is owned by group 77"},
		"uneven":           {func(c *Config) { c.Shards[ownedBy(*c, 1)] = 2 }, "unevenly"},
		"needless swap": {func(c *Config) {
			a, b := ownedBy(*c, 1), ownedBy(*c, 2)
			c.Shards[a], c.Shards[b] = 2, 1
		}, "18 shards moved, but moving 16 was enough"},
	} {
		next := good.Clone()
		tc.change(&next)
		if err := CheckChange(prev, next); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: CheckChange = %v, want an error with %q", name, err, tc.want)
		}
	}
	// Two groups may join at once, but not leave at once.
	both := mustJoin(t, prev, 4, 5)
	if err := CheckChange(prev, both); err != nil {
		t.Errorf("two groups joined: %v", err)
	}
	back := prev.Clone()
	back.Num = both.Num + 1
	if err := CheckChange(both, back); err == nil || !strings.Contains(err.Error(), "groups [4 5] left") {
		t.Errorf("two groups left at once: %v", err)
	}
	// The last group may not leave.
	last := mustJoin(t, first(), 1)
	none := first()
	none.Num = 2
	if err := CheckChange(last, none); err == nil || !strings.Contains(err.Error(), "no group is left") {
		t.Errorf("the last group left: %v", err)
	}
}
