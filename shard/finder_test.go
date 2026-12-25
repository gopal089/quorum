package shard

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestFinder plays through what clients meet, one situation at a time.
func TestFinder(t *testing.T) {
	r := NewRegistry()
	for i, cmd := range []Command{join(1, 1, 1, 2), join(1, 2, 3), leave(1, 3, 1), join(1, 4, 1)} {
		if _, err := r.Do(cmd); err != nil {
			t.Fatalf("setup %d: %v", i, err)
		}
	}
	// This shard goes from group 2 to group 3 with configuration 2, and stays
	// there until configuration 4 gives it to group 1.
	const i = 60
	for num, want := range []GroupID{0, 2, 3, 3, 1} {
		if got := r.configs[num].Shards[i]; got != want {
			t.Fatalf("setup: shard %d belongs to group %d in configuration %d, want %d", i, got, num, want)
		}
	}
	one := &Registry{configs: r.configs[:2], finished: map[GroupID]uint64{}, left: map[GroupID]uint64{}}

	f := new(Finder)
	expect := func(what string, r *Registry, steps ...string) {
		t.Helper()
		for n, want := range steps {
			step := f.Next()
			got := ""
			if step.Wait {
				got = "wait, "
			}
			if step.Group == NoGroup {
				res, err := r.Do(step.Ask)
				got += step.Ask.String()
				f.Heard(step.Ask, res, err)
			} else {
				got += fmt.Sprintf("group %d by %d", step.Group, step.Config)
				if !slices.Equal(step.Servers, servers(step.Group)) {
					t.Errorf("%s: group %d has servers %v", what, step.Group, step.Servers)
				}
			}
			if got != want {
				t.Fatalf("%s, step %d: %q, want %q", what, n, got, want)
			}
		}
	}

	f.Look(i)
	expect("nobody has joined", NewRegistry(), "query(latest)", "wait, query(latest)")
	expect("the first groups", one, "wait, query(latest)", "group 2 by 1")
	f.Refused(0)
	expect("group 2 has no configuration yet", one, "wait, group 2 by 1")
	f.Look(i)
	expect("a new request, with a known configuration", one, "group 2 by 1")

	f.Refused(3)
	expect("the group has gone on", r, "query(3)", "group 3 by 3")
	f.Look(i)
	expect("from now on, it starts there", r, "group 3 by 3")
	f.Refused(4)
	expect("the group has gone on again", r, "query(4)", "group 1 by 4")
	f.Refused(3)
	expect("group 3 has passed the shard on, and group 1 does not have it yet", r, "wait, group 1 by 4")
	f.Refused(2)
	expect("group 1 is even further behind", r, "query(2)", "group 3 by 2")
	f.Refused(4)
	expect("the shard has come further than that", r, "group 3 by 3")
	f.Refused(4)
	expect("so it is on its way after all", r, "wait, group 1 by 4")
	f.Refused(0)
	expect("a new group says nothing about the others", r, "group 3 by 3")

	// Group 1 is down. The controller knows that it has not even begun with
	// configuration 4.
	f.Look(i)
	expect("a new request", r, "group 1 by 4")
	f.Silent()
	expect("group 1 is down", r, "query(latest)", "groups()", "group 3 by 3")

	// It is down although it should have the shard by now.
	mustDo(t, r, finish(1, 4))
	mustDo(t, r, finish(3, 4))
	f.Look(i)
	expect("a new request", r, "group 1 by 4")
	f.Silent()
	expect("group 1 is down, and nobody else can have it", r, "query(latest)", "groups()", "wait, group 1 by 4")

	// Group 1 is gone for good, and the client does not know yet.
	mustDo(t, r, leave(1, 5, 1))
	mustDo(t, r, finish(1, 5))
	f.Silent()
	owner := r.Newest().Shards[i]
	expect("group 1 is gone", r, "query(latest)", "groups()", fmt.Sprintf("group %d by 5", owner))

	// The controller does not answer. What the client knows has to do.
	f.Refused(6)
	step := f.Next()
	f.Heard(step.Ask, Result{}, errors.New("no answer"))
	expect("no controller", nil, fmt.Sprintf("wait, group %d by 5", owner))
}

// TestFinderFindsTheShard lets a world of groups go on for a while, stops it,
// and looks for shards. Some groups do not answer, but never the one that
// serves the shard. Wherever the shard is, and whatever the client knew
// before, it has to find it without waiting: nothing would change.
func TestFinderFindsTheShard(t *testing.T) {
	const groups = 5
	found, silent, most := 0, 0, 0
	asked := make(map[int]int)
	for seed := range uint64(60) {
		rng := rand.New(rand.NewPCG(seed, 9))
		w := &world{t: t, r: NewRegistry(), members: make(map[GroupID]*member)}
		clients := []*Finder{new(Finder), new(Finder), new(Finder)}
		changes := 0
		for range 4000 {
			switch id := GroupID(1 + rng.IntN(groups)); rng.IntN(5) {
			case 0:
				if rng.IntN(5+int(seed)) == 0 { // some worlds change faster than the groups can follow
					changes++
					cmd := join(1, uint64(changes), id)
					if _, there := w.r.Newest().Groups[id]; there {
						cmd = leave(1, uint64(changes), id)
					}
					if _, err := w.r.Do(cmd); err == nil && w.members[id] == nil {
						w.members[id] = &member{at: w.r.finished[id]}
					}
				}
			case 1:
				if m := w.members[id]; m != nil {
					w.follow(id, m)
				}
			case 2:
				if m := w.members[id]; m != nil && len(m.in)+len(m.out) == 0 && m.at > 0 {
					mustDo(t, w.r, finish(id, m.at))
				}
			case 3:
				if m := w.members[id]; m != nil {
					w.handOver(id, m, rng)
				}
			}
			if rng.IntN(20) != 0 {
				continue
			}
			s := rng.IntN(Count)
			var server GroupID
			for id := range w.members {
				if w.serves(id, s) {
					if server != NoGroup {
						t.Fatalf("seed %d: groups %d and %d both serve shard %d: %s", seed, server, id, s, w)
					}
					server = id
				}
			}
			if server == NoGroup {
				continue // the first groups have just joined
			}
			down := make(map[GroupID]bool)
			for _, id := range slices.Sorted(maps.Keys(w.members)) {
				down[id] = id != server && rng.IntN(3) == 0
			}
			f := clients[rng.IntN(len(clients))]
			if rng.IntN(10) == 0 {
				f = new(Finder)
			}
			f.Look(s)
			requests := 0
			for range 1000 {
				step := f.Next()
				if step.Wait {
					t.Fatalf("seed %d: the client gave up on shard %d after %d requests, but group %d serves it: %s", seed, s, requests, server, w)
				}
				if step.Group == NoGroup {
					res, err := w.r.Do(step.Ask)
					f.Heard(step.Ask, res, err)
					continue
				}
				if requests++; step.Group == server {
					break
				}
				if down[step.Group] {
					silent++
					f.Silent()
				} else {
					f.Refused(w.at(step.Group, s))
				}
			}
			found++
			asked[requests]++
			most = max(most, requests)
		}
	}
	if found < 5000 || silent < 500 || asked[1] == found {
		t.Fatalf("only %d shards were looked for, and %d groups did not answer; the test shows little", found, silent)
	}
	t.Logf("%d shards found, %d after the first request, %d after the second, at most %d requests; %d requests got no answer", found, asked[1], asked[2], most, silent)
}

func TestFinderForgetsOldConfigurations(t *testing.T) {
	r := NewRegistry()
	mustDo(t, r, join(1, 1, 1))
	f := new(Finder)
	for n := range 3 * keepConfigs {
		cmd := join(1, uint64(n+2), 2)
		if n%2 == 1 {
			cmd = leave(1, uint64(n+2), 2)
		}
		mustDo(t, r, cmd)
		f.Look(5)
		f.by = uint64(n + 2)
		f.Heard(query(f.by), Result{Config: r.Newest()}, nil)
	}
	if len(f.configs) != keepConfigs || f.configs[r.Newest().Num].Num == 0 || f.newest != r.Newest().Num {
		t.Errorf("the finder remembers %d configurations", len(f.configs))
	}
}
