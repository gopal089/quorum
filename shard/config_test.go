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

func first() Config { return Config{Groups: map[GroupID][]string{}} }

func mustJoin(t *testing.T, c Config, id GroupID) Config {
	t.Helper()
	next, err := c.Join(id, servers(id))
	if err != nil {
		t.Fatalf("join %d: %v", id, err)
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
		{leave: 2, moves: 64, owned: map[GroupID]int{}},
		{join: 9, moves: 64, owned: map[GroupID]int{9: 64}},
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

func TestJoinAndLeaveRefuse(t *testing.T) {
	c := mustJoin(t, mustJoin(t, first(), 1), 2)
	before := c.Clone()
	for name, tc := range map[string]struct {
		do   func() (Config, error)
		want error
	}{
		"join again":        {func() (Config, error) { return c.Join(1, servers(1)) }, ErrGroupExists},
		"join, new servers": {func() (Config, error) { return c.Join(1, servers(5)) }, ErrGroupExists},
		"leave twice":       {func() (Config, error) { return c.Leave(3) }, ErrUnknownGroup},
		"leave nobody":      {func() (Config, error) { return c.Leave(NoGroup) }, ErrUnknownGroup},
		"join as nobody":    {func() (Config, error) { return c.Join(NoGroup, servers(1)) }, ErrInvalidCommand},
		"join, no servers":  {func() (Config, error) { return c.Join(3, nil) }, ErrInvalidCommand},
	} {
		if _, err := tc.do(); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
	if !c.Equal(before) {
		t.Error("a refused change modified the configuration")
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
	for len(c.Groups) > 0 {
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

// randomChanges makes a chain of n configurations by random joins and
// leaves of up to 100 groups, and calls visit with each one and the one
// before it.
func randomChanges(t *testing.T, seed uint64, n int, visit func(prev, next Config)) Config {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 99))
	groups := 2 + rng.IntN(99)
	c := first()
	for range n {
		id := GroupID(1 + rng.IntN(groups))
		var next Config
		if _, ok := c.Groups[id]; ok {
			next = mustLeave(t, c, id)
		} else {
			next = mustJoin(t, c, id)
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
			if err := next.validate(); err != nil {
				t.Fatalf("seed %d: configuration %d: %v", seed, next.Num, err)
			}
		})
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
	c2, err := c1.Join(2, list)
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
		"two groups added": {func(c *Config) { c.Groups[5] = servers(5) }, "2 groups joined or left"},
		"nothing changed":  {func(c *Config) { delete(c.Groups, 4) }, "0 groups joined or left"},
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
	// After the last group has left, nobody may own anything.
	last := mustJoin(t, first(), 1)
	none := mustLeave(t, last, 1)
	if err := CheckChange(last, none); err != nil {
		t.Fatal(err)
	}
	none.Shards[0] = 1
	if err := CheckChange(last, none); err == nil {
		t.Error("a shard owned by the group that left was accepted")
	}
}
