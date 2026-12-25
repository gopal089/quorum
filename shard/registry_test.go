package shard

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func finish(id GroupID, num uint64) Command { return Command{Op: OpFinish, Group: id, Num: num} }

func mustDo(t testing.TB, r *Registry, cmd Command) Result {
	t.Helper()
	res, err := r.Do(cmd)
	if err != nil {
		t.Fatalf("%v: %v", cmd, err)
	}
	return res
}

// TestProgress follows three groups through a few changes and checks what
// the registry says about them at every step.
func TestProgress(t *testing.T) {
	r := NewRegistry()
	if got := mustDo(t, r, Command{Op: OpGroups}).Groups; len(got) != 0 {
		t.Fatalf("groups before the first one has joined: %+v", got)
	}
	in := func(id GroupID, finished uint64) Progress { return Progress{Servers: servers(id), Finished: finished} }
	out := func(id GroupID, finished, left uint64, needed ...GroupID) Progress {
		return Progress{Servers: servers(id), Finished: finished, Left: left, NeededBy: needed}
	}
	safe := func(p Progress) Progress { p.SafeToStop = true; return p }
	for i, step := range []struct {
		cmd  Command
		want map[GroupID]Progress
	}{
		{join(1, 1, 1, 2), map[GroupID]Progress{1: in(1, 0), 2: in(2, 0)}},
		{finish(1, 1), map[GroupID]Progress{1: in(1, 1), 2: in(2, 0)}},
		// Group 3 has nothing to do before configuration 2.
		{join(1, 2, 3), map[GroupID]Progress{1: in(1, 1), 2: in(2, 0), 3: in(3, 1)}},
		// Group 2 leaves, and still has everything.
		{leave(1, 3, 2), map[GroupID]Progress{1: in(1, 1), 2: out(2, 0, 3, 1, 3), 3: in(3, 1)}},
		{finish(3, 2), map[GroupID]Progress{1: in(1, 1), 2: out(2, 0, 3, 1), 3: in(3, 2)}},
		// Now it has nothing left, but group 1 may be waiting for its answer.
		{finish(2, 3), map[GroupID]Progress{1: in(1, 1), 2: out(2, 3, 3, 1), 3: in(3, 2)}},
		// An old report that arrives late changes nothing.
		{finish(2, 1), map[GroupID]Progress{1: in(1, 1), 2: out(2, 3, 3, 1), 3: in(3, 2)}},
		{finish(1, 2), map[GroupID]Progress{1: in(1, 2), 2: safe(out(2, 3, 3)), 3: in(3, 2)}},
		// Group 1 leaves. Group 2 is gone for good, so nobody waits for it.
		{leave(1, 4, 1), map[GroupID]Progress{1: out(1, 2, 4, 3), 2: safe(out(2, 3, 3)), 3: in(3, 2)}},
		{finish(1, 4), map[GroupID]Progress{1: out(1, 4, 4, 3), 2: safe(out(2, 3, 3)), 3: in(3, 2)}},
		{finish(3, 4), map[GroupID]Progress{1: safe(out(1, 4, 4)), 2: safe(out(2, 3, 3)), 3: in(3, 4)}},
		// Group 2 comes back. It starts right before the configuration that
		// brings it back.
		{join(1, 5, 2), map[GroupID]Progress{1: safe(out(1, 4, 4)), 2: in(2, 4), 3: in(3, 4)}},
		// It leaves and comes back without having finished either: it still
		// has to go through both.
		{leave(1, 6, 2), map[GroupID]Progress{1: safe(out(1, 4, 4)), 2: out(2, 4, 6, 3), 3: in(3, 4)}},
		{join(1, 7, 2), map[GroupID]Progress{1: safe(out(1, 4, 4)), 2: in(2, 4), 3: in(3, 4)}},
	} {
		mustDo(t, r, step.cmd)
		if got := mustDo(t, r, Command{Op: OpGroups}).Groups; !reflect.DeepEqual(got, step.want) {
			t.Fatalf("step %d, %v:\n got  %+v\n want %+v", i, step.cmd, got, step.want)
		}
	}

	before := r.Hash()
	for _, tc := range []struct {
		cmd  Command
		want error
		text string
	}{
		{finish(9, 1), ErrUnknownGroup, "group 9, in configuration 7"},
		{finish(2, 8), ErrUnknownConfig, "group 2 says it has finished 8, the newest is 7"},
	} {
		if _, err := r.Do(tc.cmd); !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.text) {
			t.Errorf("%v: %v, want %v with %q", tc.cmd, err, tc.want, tc.text)
		}
	}
	if r.Hash() != before {
		t.Error("a refused report changed the registry")
	}
}

func TestRegistryClone(t *testing.T) {
	r := NewRegistry()
	mustDo(t, r, join(1, 1, 1, 2))
	twin := r.Clone()
	if !twin.Equal(r) || twin.Hash() != r.Hash() {
		t.Fatal("a clone is not equal")
	}
	for _, cmd := range []Command{finish(1, 1), join(1, 2, 3), leave(1, 3, 1)} {
		before := r.Clone()
		mustDo(t, r, cmd)
		if r.Equal(before) || r.Hash() == before.Hash() {
			t.Errorf("%v changed nothing", cmd)
		}
		mustDo(t, before, cmd)
		if !r.Equal(before) || r.Hash() != before.Hash() {
			t.Errorf("%v led to two different registries", cmd)
		}
	}
	// Both go on from the same history, in different ways.
	mustDo(t, twin, join(1, 2, 4))
	if len(twin.configs) != 3 || len(r.configs) != 4 || twin.Newest().Groups[4] == nil || r.configs[2].Groups[4] != nil {
		t.Errorf("changing one registry changed the other: %v and %v", twin.configs, r.configs)
	}
}

// TestSafeToStop plays through how groups follow the configurations, in the
// roughest way possible: every step is one random thing that may happen
// next, and a group's answers can take forever to arrive. Whenever the
// registry says that a group can be stopped, it is stopped, and forgets
// everything. If it was still needed, some group never gets its answer, and
// if it still had a shard, that shard is gone.
func TestSafeToStop(t *testing.T) {
	const groups = 5
	stopped, returned := 0, 0
	for seed := range uint64(100) {
		rng := rand.New(rand.NewPCG(seed, 5))
		r := NewRegistry()
		w := &world{t: t, r: r, members: make(map[GroupID]*member)}
		changes := 0
		for step := 0; ; step++ {
			calm := step > 10_000
			if calm && w.settled() {
				break
			}
			if step > 100_000 {
				t.Fatalf("seed %d: the groups are stuck: %s", seed, w)
			}
			if !calm && rng.IntN(50+3*int(seed)) == 0 { // from too fast to follow to one at a time
				changes++
				id := GroupID(1 + rng.IntN(groups))
				cmd := join(1, uint64(changes), id)
				if _, there := r.Newest().Groups[id]; there {
					cmd = leave(1, uint64(changes), id)
				}
				_, before := r.finished[id]
				if _, err := r.Do(cmd); err == nil && cmd.Op == OpJoin && w.members[id] == nil {
					// New servers with empty disks go on where the controller tells
					// them to, and they must not be expected to have anything.
					m := &member{at: r.Groups()[id].Finished}
					if n := r.configs[m.at].Owned()[id]; n != 0 {
						t.Fatalf("seed %d: group %d starts at configuration %d, where it owns %d shards: %s", seed, id, m.at, n, w)
					}
					w.members[id] = m
					if before {
						returned++
					}
				}
				continue
			}
			id := GroupID(1 + rng.IntN(groups))
			m := w.members[id]
			if m == nil {
				continue
			}
			switch rng.IntN(4) {
			case 0:
				w.follow(id, m)
			case 1:
				if len(m.in)+len(m.out) == 0 && m.at > 0 {
					mustDo(t, r, finish(id, m.at))
				}
			case 2:
				w.handOver(id, m, rng)
			case 3:
				if r.Groups()[id].SafeToStop {
					w.stop(id)
					stopped++
				}
			}
		}
		// Everybody has finished the newest configuration, and each shard is
		// where it belongs.
		newest := r.Newest()
		for s, owner := range newest.Shards {
			if m := w.members[owner]; m == nil || !m.has[s] {
				t.Fatalf("seed %d: group %d does not have shard %d: %s", seed, owner, s, w)
			}
		}
	}
	if stopped < 1000 || returned < 500 {
		t.Fatalf("only %d groups were stopped and %d came back; the test shows little", stopped, returned)
	}
	t.Logf("%d times a group was stopped, and %d times it came back with empty disks", stopped, returned)
}

// world is a set of groups for TestSafeToStop. Handing a shard over has two
// parts, as in reality: the new owner has it, and the old owner knows that.
type world struct {
	t       *testing.T
	r       *Registry
	members map[GroupID]*member
}

type member struct {
	at  uint64 // the configuration the group is at
	has [Count]bool
	in  []int           // shards it waits for
	out map[int]GroupID // shards that go to another group, which has not confirmed them
}

// follow lets a group go to the next configuration, if there is one and it
// has finished with the last one, and has said so.
func (w *world) follow(id GroupID, m *member) {
	if len(m.in)+len(m.out) != 0 || w.r.finished[id] < m.at || m.at+1 >= uint64(len(w.r.configs)) {
		return
	}
	old, cfg := w.r.configs[m.at], w.r.configs[m.at+1]
	m.at, m.out = cfg.Num, make(map[int]GroupID)
	for s, owner := range cfg.Shards {
		switch was := old.Shards[s]; {
		case owner == id && was == NoGroup:
			m.has[s] = true
		case owner == id && was != id:
			m.in = append(m.in, s)
		case owner != id && was == id:
			if !m.has[s] {
				w.t.Fatalf("group %d has to hand over shard %d, but does not have it: %s", id, s, w)
			}
			m.out[s] = owner
		}
	}
}

// handOver tries some of the shards that a group has to hand over. If the
// answer gets lost, the new owner has the shard, but the old one does not
// know.
func (w *world) handOver(id GroupID, m *member, rng *rand.Rand) {
	for _, s := range slices.Sorted(maps.Keys(m.out)) {
		owner := w.members[m.out[s]]
		if owner == nil || owner.at < m.at || rng.IntN(3) == 0 {
			continue // stopped, not there yet, or the shard itself gets lost
		}
		if i := slices.Index(owner.in, s); i >= 0 && owner.at == m.at {
			owner.in, owner.has[s] = slices.Delete(owner.in, i, i+1), true
		}
		if rng.IntN(3) != 0 {
			delete(m.out, s)
			m.has[s] = false
		}
	}
}

// stop shuts a group down and deletes its data.
func (w *world) stop(id GroupID) {
	m := w.members[id]
	if len(m.in)+len(m.out) != 0 || slices.Contains(m.has[:], true) {
		w.t.Fatalf("group %d was stopped, but it still had something to do: %s", id, w)
	}
	for other, o := range w.members {
		for s, to := range o.out {
			if to == id {
				w.t.Fatalf("group %d was stopped, but group %d still needs its answer about shard %d: %s", id, other, s, w)
			}
		}
	}
	delete(w.members, id)
}

// serves reports whether a group answers for shard s.
func (w *world) serves(id GroupID, s int) bool {
	m := w.members[id]
	if m == nil || !m.has[s] {
		return false
	}
	to, leaves := m.out[s]
	if !leaves {
		return true
	}
	next := w.members[to] // it may have the shard already, although the old owner does not know
	return next == nil || next.at < m.at || slices.Contains(next.in, s)
}

// at returns the configuration that a group names when it refuses a request
// for shard s.
func (w *world) at(id GroupID, s int) uint64 {
	m := w.members[id]
	if slices.Contains(m.in, s) {
		return m.at - 1
	}
	return m.at
}

// settled reports whether every group has finished the newest configuration
// and said so, and all groups that left have been stopped.
func (w *world) settled() bool {
	newest := w.r.Newest()
	for id := range newest.Groups {
		if w.r.finished[id] != newest.Num {
			return false
		}
	}
	return len(w.members) == len(newest.Groups)
}

func (w *world) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v", w.r.Newest())
	for _, id := range slices.Sorted(maps.Keys(w.members)) {
		m := w.members[id]
		fmt.Fprintf(&b, "\n  group %d is at configuration %d, waits for shards %v and hands over %v", id, m.at, m.in, m.out)
	}
	return b.String()
}
