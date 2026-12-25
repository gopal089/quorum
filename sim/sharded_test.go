package sim

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/shard"
)

func mustNewSharded(t testing.TB, cfg Config) *Sharded {
	t.Helper()
	s, err := NewSharded(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestShardedStory checks that the story of a run tells how groups join,
// how shards move, and how clients find them.
func TestShardedStory(t *testing.T) {
	s := mustNewSharded(t, Config{Seed: 12, DataGroups: 3, Clients: 3, OpRate: 0.3, Keys: 8, LeaderCrashEvery: 150, SnapshotEvery: 20, PartitionRate: 0.002, PieceSize: 25})
	s.Run(2000)
	log := s.EventLog()
	story, left := s.Story()
	for _, want := range []string{
		"controller  client a1 sends join(g", "controller  client a2 sends ",
		"makes configuration 1 (shards per group: g", "makes configuration 2 (shards per group: g",
		"to its log as entry ", "adds configuration 1 to its log as entry ", "adds configuration 2 to its log as entry ",
		"goes by configuration 2 (shards per group: g", ") from now on: g", " serves ", ", hands over ", ", gets ",
		"adds stop(shard ", "stops serving shard ", ", which goes to g",
		"-n1 sends shard ", ", bytes 1-25 of ", "→ ready for byte 26, after ", "→ all of it is there, after ",
		"has all of shard ", ", and serves it from now on", "adds delete(shard ", "deletes its copy of shard ",
		"'s finish(g1, 1) to its log as entry ", "configuration 2, to start with",
		"clients     client c1 asks g", " for shard ", ", going by configuration 2",
		"refused, wrong group: shard ", " is on its way here from group ", " belongs to group ",
		"waits a moment, because nobody serves shard ",
		"network     NETWORK PARTITION: g", " cannot reach each other (for ",
		"SHUT DOWN for good, disks and all: the shard controller says that nobody needs this group any more",
		"NEW SERVERS start, with empty disks",
		"g2          n2 crashes", "SNAPSHOT of its configurations", "SNAPSHOT of its key-value store",
	} {
		if !strings.Contains(story, want) {
			t.Errorf("the story has no %q", want)
		}
	}
	quiet := []string{"sends the question how much of shard ", "client operator sends groups()", "→ not ready, it is still at configuration "}
	for _, want := range quiet {
		if !strings.Contains(log, want) || strings.Contains(story, want) && want != quiet[0] {
			t.Errorf("%q should be in the event log, but not in the story", want)
		}
	}
	if n := strings.Count(log, "\n") - strings.Count(story, "\n"); n != left || left < len(s.Events())/4 {
		t.Errorf("the story leaves out %d of %d events, and says %d", n, len(s.Events()), left)
	}
	if t.Failed() {
		t.Log(tail(story, 60))
	}
	if v := s.Violations(); len(v) > 0 {
		t.Fatal(v[0])
	}
	for _, e := range s.Events() {
		if e.Cluster == "" {
			t.Fatalf("an event does not say which cluster it is about: %v", e)
		}
	}
}

// TestShardedConverges stops the chaos after 500 ticks. Then every client
// must get its answer, every group must follow the configurations to the
// newest one, and every key must be where that one says, with everything in
// it that the clients have written.
func TestShardedConverges(t *testing.T) {
	t.Parallel()
	const seeds, bound = 150, 2000
	keys, slowest, behind := 0, 0, 0
	for seed := int64(1); seed <= seeds; seed++ {
		cfg := ShardedConfig(seed)
		cfg.CalmAt = 500
		s := mustNewSharded(t, cfg)
		s.Run(cfg.CalmAt)
		unknown := s.Stats().OpsUnknown
		for _, g := range s.groups {
			if num, _ := s.GroupConfig(g.id); num+1 < s.newest().Num {
				behind++
				break
			}
		}
		if !s.RunUntil(func() bool { return s.ClientsBusy() == 0 && s.Converged() }, bound) {
			t.Fatalf("seed %d: not converged %d ticks after the chaos stopped\nreplay: %s\n%s",
				seed, bound, replayHint(s.Config(), s.Now()), tail(s.EventLog(), 30))
		}
		slowest = max(slowest, s.Now()-cfg.CalmAt)
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v", seed, v[0])
		}
		if got := s.Stats().OpsUnknown; got > unknown+cfg.Clients {
			t.Fatalf("seed %d: %d operations were given up on after the chaos stopped", seed, got-unknown)
		}
		newest := s.newest()
		for i, owner := range newest.Shards {
			for _, g := range s.groups {
				for _, sn := range g.sim.nodes {
					if g.sim.off {
						continue
					}
					store := sn.rep.(groupReplica).state.Shard(i)
					switch {
					case (store != nil) != (g.id == owner):
						t.Fatalf("seed %d: n%d of g%d has a copy of shard %d: %v, but it belongs to g%d in %v", seed, sn.id, g.id, i, store != nil, owner, newest)
					case store != nil && missing(store, s.referee.truth[i]) != "":
						t.Fatalf("seed %d: shard %d on n%d of g%d: %s", seed, i, sn.id, g.id, missing(store, s.referee.truth[i]))
					case store != nil:
						keys += store.Len()
					}
				}
			}
		}
	}
	if keys < seeds*3*4 || behind < seeds/4 {
		t.Fatalf("only %d copies of keys were looked at, and in %d runs a group was more than one configuration behind; the test shows little", keys, behind)
	}
	t.Logf("%d runs converged within %d ticks (bound %d); in %d of them, a group was more than one configuration behind when the chaos stopped", seeds, slowest, bound, behind)
}

// TestShardedPowerCuts lets every node of every cluster save a snapshot after
// each entry, under many power cuts. So every state that a shard can be in
// while it moves is restored from a snapshot, and some power cuts hit a
// leader right after it has told somebody about a step, before any other
// node has made it.
func TestShardedPowerCuts(t *testing.T) {
	t.Parallel()
	cuts, moves := 0, 0
	for seed := int64(101); seed <= 180; seed++ {
		cfg := ShardedConfig(seed)
		cfg.SnapshotEvery, cfg.KeepEntries, cfg.PowerCutRate = 1, 0, 0.02
		s := mustNewSharded(t, cfg)
		s.Run(ShardedTicks)
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, v[0], replayHint(s.Config(), s.Now()))
		}
		if lost := s.LostData(); lost != "" {
			t.Fatalf("seed %d: %s\nreplay: %s", seed, lost, replayHint(s.Config(), s.Now()))
		}
		if r := s.CheckLinearizable(time.Minute); !r.Linearizable {
			t.Fatalf("seed %d: not linearizable (keys %v)\nreplay: %s", seed, r.BadKeys, replayHint(s.Config(), s.Now()))
		}
		cuts += s.Stats().SnapshotPowerCuts
		moves += s.Stats().DataMoves
	}
	if cuts < 400 || moves < 100 {
		t.Fatalf("only %d power cuts hit a snapshot being saved, and only %d shards with data moved; the test shows little", cuts, moves)
	}
}

// stage is a sharded Quorum without faults of its own, on which a test does
// what it wants.
type stage struct {
	*Sharded
	t     *testing.T
	admin *simClient
	asked int
	res   *clientResponse
}

func newStage(t *testing.T, cfg Config) *stage {
	t.Helper()
	cfg.DataGroups, cfg.AdminRate = 3, 1e-12
	st := &stage{Sharded: mustNewSharded(t, cfg), t: t}
	st.admin = st.controller.addAgent("admin", func(resp *clientResponse) { st.res = resp })
	return st
}

// until runs until cond is true.
func (st *stage) until(what string, cond func() bool) {
	st.t.Helper()
	if !st.RunUntil(cond, 2000) {
		st.t.Fatalf("waited 2000 ticks for %s\n%s", what, tail(st.EventLog(), 40))
	}
}

// change adds or removes groups.
func (st *stage) change(op shard.Op, ids ...shard.GroupID) shard.Config {
	st.t.Helper()
	st.asked++
	cmd := shard.Command{Op: op, ClientID: 77, Seq: uint64(st.asked)}
	if op == shard.OpLeave {
		cmd.Group = ids[0]
	} else {
		cmd.Groups = make(map[shard.GroupID][]string)
		for _, id := range ids {
			cmd.Groups[id] = []string{fmt.Sprintf("g%d-%d", id, st.asked)}
		}
	}
	st.res = nil
	st.controller.ask(st.admin, st.admin.seq+1, cmd)
	st.until("a new configuration", func() bool { return st.res != nil })
	if st.res.err != nil {
		st.t.Fatal(st.res.err)
	}
	return st.newest()
}

// ask sends one request to a group and waits for the answer.
func (st *stage) ask(id shard.GroupID, cmd kv.Command) (kv.Result, error) {
	st.t.Helper()
	var got *clientResponse
	agent := st.groups[id-1].sim.addAgent("test", func(resp *clientResponse) { got = resp })
	st.groups[id-1].sim.ask(agent, 1, group.Command{KV: cmd})
	st.until("an answer", func() bool { return got != nil || agent.op == nil })
	if got == nil {
		return kv.Result{}, errNoAnswer
	}
	res, _ := got.res.(group.Result)
	return res.KV, got.err
}

// movingKey returns a key in a shard that goes from one group to another
// with the change that is about to be made.
func movingKey(t *testing.T, before, after shard.Config, from, to shard.GroupID) string {
	t.Helper()
	for n := range 10_000 {
		if i := shard.Of(fmt.Sprintf("key%d", n)); before.Shards[i] == from && after.Shards[i] == to {
			return fmt.Sprintf("key%d", n)
		}
	}
	t.Fatalf("no shard goes from g%d to g%d", from, to)
	return ""
}

// TestMoveSurvivesCrashesAtEveryStep stops the old owner of a shard, the new
// one, or both, right after each step of the move, and also the shard
// controller. Either only the leader stops or all nodes at once, so that
// nothing is left but what is on their disks. After a while they start
// again. The move has to go on where it was, with nothing lost, and a
// request that was carried out before must be recognised after it.
func TestMoveSurvivesCrashesAtEveryStep(t *testing.T) {
	t.Parallel()
	const from, to = shard.GroupID(1), shard.GroupID(3)
	type look struct{ old, new *group.State }
	steps := []struct {
		name    string
		reached func(l look, i int) bool
	}{
		{"the old owner has the configuration", func(l look, i int) bool { return l.old.ConfigNum() == 2 }},
		{"the new owner has the configuration", func(l look, i int) bool { return l.new.ConfigNum() == 2 }},
		{"the old owner has stopped", func(l look, i int) bool { return l.old.ConfigNum() == 2 && !l.old.Serves(i) }},
		{"a piece has arrived", func(l look, i int) bool {
			return slices.ContainsFunc(l.new.View().Arrivals, func(a group.Arrival) bool { return a.Shard == i && a.Received > 0 })
		}},
		{"the new owner has started", func(l look, i int) bool { return l.new.Serves(i) }},
		{"the old copy is gone", func(l look, i int) bool { return l.new.Serves(i) && l.old.Shard(i) == nil }},
	}
	victims := map[string][]int{"the old owner": {int(from)}, "the new owner": {int(to)}, "both": {int(from), int(to)}, "everybody": {0, 1, 2, 3}}
	seed := int64(0)
	for _, step := range steps {
		for _, who := range []string{"the old owner", "the new owner", "both", "everybody"} {
			for _, all := range []bool{false, true} {
				seed++
				name := fmt.Sprintf("%s, %s stops (all nodes: %v)", step.name, who, all)
				st := newStage(t, Config{Seed: seed, PieceSize: 9, SnapshotEvery: uint64(seed % 5), KeepEntries: 1})
				one := st.change(shard.OpJoin, 1, 2)
				two, err := one.Join(map[shard.GroupID][]string{3: {"x"}})
				if err != nil {
					t.Fatal(err)
				}
				key := movingKey(t, one, two, from, to)
				i := shard.Of(key)
				st.until("the first configuration", st.Converged)
				write := kv.Command{Op: kv.OpAppend, Key: key, Value: []byte("once;"), ClientID: 5, Seq: 1}
				if _, err := st.ask(from, write); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				st.change(shard.OpJoin, 3)
				st.until(step.name, func() bool { return step.reached(look{st.referee.states[from-1], st.referee.states[to-1]}, i) })
				var stopped []func()
				for _, n := range victims[who] {
					c := st.Clusters()[n]
					for id := uint64(1); id <= 3; id++ {
						leader, _, _ := c.Leader()
						if _, up := c.Status(id); up && (all || id == leader) {
							c.Crash(id)
							stopped = append(stopped, func() {
								if err := c.Restart(id); err != nil {
									t.Error(err)
								}
							})
						}
					}
				}
				st.Run(30)
				for _, start := range stopped {
					start()
				}
				st.until("the move to end", func() bool { return st.newest().Num == 2 && st.Converged() })
				if v := st.Violations(); len(v) > 0 {
					t.Fatalf("%s: %v", name, v[0])
				}
				if res, err := st.ask(to, write); err != nil || !res.Duplicate {
					t.Fatalf("%s: the request again, at the new owner: %+v, %v; want a duplicate", name, res, err)
				}
				if res, err := st.ask(to, kv.Command{Op: kv.OpGet, Key: key}); err != nil || string(res.Value) != "once;" {
					t.Fatalf("%s: %s = %q, %v", name, key, res.Value, err)
				}
				if _, err := st.ask(from, write); err == nil {
					t.Fatalf("%s: the old owner still answers", name)
				}
			}
		}
	}
}

// TestGroupThatIsDownBlocksNobody adds a group that is not running. The
// shards that it is to get stay where they are, and keep working. So do all
// others. Once the group is there, they move.
func TestGroupThatIsDownBlocksNobody(t *testing.T) {
	t.Parallel()
	st := newStage(t, Config{Seed: 5, Clients: 5, OpRate: 1, Keys: 12, GiveUpAfter: 400})
	st.change(shard.OpJoin, 1, 2)
	st.until("the first configuration", st.Converged)
	for id := uint64(1); id <= 3; id++ {
		st.groups[2].sim.Crash(id)
	}
	st.change(shard.OpJoin, 3)
	before := st.Stats()
	st.Run(1500)
	if during := st.Stats(); during.OpsUnknown != before.OpsUnknown || during.OpsDone < before.OpsDone+100 || during.Moves != 0 {
		t.Fatalf("while g3 is down, %d operations were answered, %d were given up on, and %d shards moved",
			during.OpsDone-before.OpsDone, during.OpsUnknown-before.OpsUnknown, during.Moves)
	}
	st.change(shard.OpLeave, 2) // this has to wait
	st.Run(300)
	if num, _ := st.GroupConfig(1); num != 2 {
		t.Fatalf("g1 is at configuration %d, although configuration 2 cannot be finished yet", num)
	}
	for id := uint64(1); id <= 3; id++ {
		if err := st.groups[2].sim.Restart(id); err != nil {
			t.Fatal(err)
		}
	}
	st.until("both changes", func() bool {
		one, done := st.GroupConfig(1)
		three, too := st.GroupConfig(3)
		return one == 3 && three == 3 && done && too
	})
	if v := st.Violations(); len(v) > 0 {
		t.Fatal(v[0])
	}
	if r := st.CheckLinearizable(time.Minute); !r.Linearizable {
		t.Fatalf("not linearizable (keys %v)", r.BadKeys)
	}
}

// TestGroupIsKeptWhileSomebodyNeedsIt lets two groups leave, one after the
// other. The first one hands shards over to the second, but the last answers
// do not reach it, because the connection breaks. The second one goes on,
// leaves as well, and has nothing left. If it were shut down now, the first
// one would ask for its answers forever.
func TestGroupIsKeptWhileSomebodyNeedsIt(t *testing.T) {
	t.Parallel()
	st := newStage(t, Config{Seed: 8})
	st.change(shard.OpJoin, 1, 2, 3)
	st.until("the first configuration", st.Converged)
	st.change(shard.OpLeave, 1)
	movesTo := func(from, to shard.GroupID) int {
		n := 0
		for _, m := range st.referee.states[from-1].View().Moves {
			if m.To == to {
				n++
			}
		}
		return n
	}
	at := func(id shard.GroupID, num uint64) bool {
		is, done := st.GroupConfig(id)
		return is == num && done
	}
	st.until("g2 to have all shards from g1, before g1 knows it", func() bool { return at(2, 2) && movesTo(1, 2) > 0 })
	st.cut = &linkCut{a: 1, b: 2, until: forever}

	st.change(shard.OpLeave, 2)
	st.until("g2 to have handed over everything", func() bool { return at(2, 3) })
	st.until("g3 to have everything", func() bool { return at(3, 3) })
	st.Run(400)
	if movesTo(1, 2) == 0 {
		t.Fatal("setup: g1 has heard g2's answers after all")
	}
	if n := st.Stats().Retired; n != 0 || st.groups[1].sim.off {
		t.Fatal("g2 was shut down while g1 still needed it")
	}
	var progress map[shard.GroupID]shard.Progress
	operator := st.controller.addAgent("test", func(resp *clientResponse) { progress = resp.res.(shard.Result).Groups })
	st.controller.ask(operator, 1, shard.Command{Op: shard.OpGroups})
	st.until("the controller's answer", func() bool { return progress != nil })
	if p := progress[2]; p.SafeToStop || p.Finished != 3 || p.Left != 3 || !slices.Equal(p.NeededBy, []shard.GroupID{1}) {
		t.Fatalf("the controller says about g2: %+v", p)
	}

	st.cut = nil
	st.until("both groups to be shut down", func() bool { return st.Stats().Retired >= 2 })
	if v := st.Violations(); len(v) > 0 {
		t.Fatal(v[0])
	}
}

// TestReadsThroughTheLogOfMovingShards runs the sharded profile with
// Config.LogReads. Then reads leave a trace in the memory that recognises
// retried requests, values and all, and that has to move along.
func TestReadsThroughTheLogOfMovingShards(t *testing.T) {
	t.Parallel()
	moves := 0
	for seed := int64(1); seed <= 40; seed++ {
		cfg := ShardedConfig(seed)
		cfg.LogReads = true
		s := mustNewSharded(t, cfg)
		s.Run(ShardedTicks)
		if v := s.Violations(); len(v) > 0 {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, v[0], replayHint(s.Config(), s.Now()))
		}
		if r := s.CheckLinearizable(time.Minute); !r.Linearizable {
			t.Fatalf("seed %d: not linearizable (keys %v)\nreplay: %s", seed, r.BadKeys, replayHint(s.Config(), s.Now()))
		}
		moves += s.Stats().DataMoves
	}
	if moves < 100 {
		t.Fatalf("only %d shards with data moved; the test shows little", moves)
	}
}

// TestPlantedBugsHarmClients looks at the planted bugs of the data groups
// from the outside. The referee knows the rules and sees every mistake at
// once, so one might think that the rules are all there is to it. But each of
// these bugs does harm that clients notice.
func TestPlantedBugsHarmClients(t *testing.T) {
	const seeds = 40
	for _, tc := range []struct {
		bug   bugs.Set
		how   string
		least int // of the 40 runs
	}{
		{bugs.ServeUnowned, "answers that no single copy of the data could give", 30},
		{bugs.ServeAfterHandoff, "answers that no single copy of the data could give", 2},
		{bugs.LoseRetryRecords, "answers that no single copy of the data could give", 2},
		{bugs.DeleteTooEarly, "a shard that never comes back", 10},
	} {
		t.Run(tc.bug.String(), func(t *testing.T) {
			t.Parallel()
			harmed := 0
			for seed := int64(1); seed <= seeds; seed++ {
				cfg := ShardedConfig(seed)
				cfg.Bugs = tc.bug
				if tc.bug == bugs.DeleteTooEarly {
					cfg.CalmAt = ShardedTicks
				}
				s := mustNewSharded(t, cfg)
				s.Run(ShardedTicks)
				if tc.bug == bugs.DeleteTooEarly {
					if !s.RunUntil(s.Converged, 2000) {
						harmed++
					}
				} else if r := s.CheckLinearizable(time.Minute); !r.Linearizable {
					harmed++
					if len(r.BadKeys) == 0 {
						t.Errorf("seed %d: the failure is not about any key", seed)
					}
				}
				for _, v := range s.Violations() {
					if v.Property != ShardOwnership && v.Property != NoDataLost {
						t.Errorf("seed %d: the planted bug broke something else: %v", seed, v)
					}
				}
			}
			if harmed < tc.least {
				t.Fatalf("only %d of %d runs had %s", harmed, seeds, tc.how)
			}
			t.Logf("%d of %d runs had %s", harmed, seeds, tc.how)
		})
	}
}

// TestRefereeJudgesDataGroups puts entries into the groups' logs that no
// correct group would have there, and expects the referee to notice. It also
// spoils what the referee sees of a group.
func TestRefereeJudgesDataGroups(t *testing.T) {
	type world struct {
		*stage
		one, two, three shard.Config
		key             string // goes from g1 to g3 with configuration 2
		i               int
	}
	// ready returns a Quorum in which g3 is about to join.
	ready := func() *world {
		t.Helper()
		w := &world{stage: newStage(t, Config{Seed: 3, PieceSize: 1000})}
		w.one = w.change(shard.OpJoin, 1, 2)
		w.until("the first configuration", w.Converged)
		var err error
		if w.two, err = w.one.Join(map[shard.GroupID][]string{3: {"x"}}); err != nil {
			t.Fatal(err)
		}
		if w.three, err = w.two.Leave(2); err != nil {
			t.Fatal(err)
		}
		w.key = movingKey(t, w.one, w.two, 1, 3)
		w.i = shard.Of(w.key)
		if _, err := w.stage.ask(1, kv.Command{Op: kv.OpPut, Key: w.key, Value: []byte("v"), ClientID: 5, Seq: 1}); err != nil {
			t.Fatal(err)
		}
		return w
	}
	// say puts a command into a group's log, as far as the referee knows.
	say := func(w *world, id shard.GroupID, cmd group.Command) {
		t.Helper()
		data, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		g := w.groups[id-1].sim
		w.referee.committed(id, g, g.nodes[0], raft.Entry{Index: w.referee.index[id-1] + 1, Term: 9, Data: data})
	}
	adopt := func(id shard.GroupID, cfg shard.Config) group.Command {
		return group.Command{Adopt: &group.Adoption{Group: id, Config: cfg}}
	}
	put := func(key string, seq uint64) group.Command {
		return group.Command{KV: kv.Command{Op: kv.OpPut, Key: key, Value: []byte("w"), ClientID: 5, Seq: seq}}
	}
	piece := func(w *world) group.Command {
		t.Helper()
		for _, m := range w.referee.states[0].View().Moves {
			if m.Shard == w.i {
				h := &group.Handover{Reached: 2}
				h.Heard(group.Receipt{Config: 2})
				send, _ := h.Next(m, 1000)
				return group.Command{Piece: send}
			}
		}
		t.Fatal("setup: the shard does not move")
		return group.Command{}
	}
	id := func(w *world) *group.MoveID { return &group.MoveID{Config: 2, Shard: w.i} }

	for name, tc := range map[string]struct {
		do   func(w *world)
		want string // the property and a part of the text; empty if all is well
	}{
		"a correct move": {func(w *world) {
			w.change(shard.OpJoin, 3)
			say(w, 1, adopt(1, w.newest()))
			say(w, 1, put(w.key, 2)) // it may still do that
			say(w, 3, adopt(3, w.one))
			say(w, 3, adopt(3, w.newest()))
			say(w, 1, group.Command{Stop: id(w)})
			say(w, 1, put(w.key, 3)) // refused
			say(w, 3, piece(w))
			say(w, 1, group.Command{Drop: id(w)})
			say(w, 3, put(w.key, 2)) // recognised
			say(w, 3, put(w.key, 3))
		}, ""},
		"a configuration that does not exist": {func(w *world) { say(w, 1, adopt(1, w.two)) },
			ShardOwnership + ": n1 of g1 goes to configuration 2, which the shard controller has not made"},
		"another configuration": {func(w *world) {
			w.change(shard.OpLeave, 2)
			say(w, 1, adopt(1, w.two))
		}, ShardOwnership + ": n1 goes to configuration 2 (shards per group: g1 22, g2 21, g3 21) as group 1, but the shard controller made"},
		"another group's part": {func(w *world) {
			w.change(shard.OpJoin, 3)
			say(w, 3, adopt(2, w.one))
		}, ShardOwnership + ": n1 goes to configuration 1 (shards per group: g1 32, g2 32) as group 2, but the shard controller made"},
		"a request for somebody else's shard": {func(w *world) {
			w.referee.states[1] = w.referee.states[0] // g2 believes that it is g1
			say(w, 2, put(w.key, 2))
		}, ShardOwnership + ": n1 of g2 carried out c5's put(" + "%s" + `, "w"), but g1 serves shard`},
		"two groups serve a shard": {func(w *world) {
			w.change(shard.OpJoin, 3)
			say(w, 1, adopt(1, w.newest()))
			say(w, 3, adopt(3, w.one))
			say(w, 3, adopt(3, w.newest()))
			say(w, 1, group.Command{Stop: id(w)})
			p := piece(w)
			w.referee.server[w.i] = 1
			say(w, 3, p)
		}, ShardOwnership + ": n1 of g3 starts to serve shard %d, but g1 serves shard %d"},
		"a write is missing": {func(w *world) {
			w.change(shard.OpJoin, 3)
			say(w, 1, adopt(1, w.newest()))
			say(w, 3, adopt(3, w.one))
			say(w, 3, adopt(3, w.newest()))
			say(w, 1, group.Command{Stop: id(w)})
			p := piece(w)
			w.referee.truth[w.i].Apply(kv.Command{Op: kv.OpAppend, Key: w.key, Value: []byte("+")})
			say(w, 3, p)
		}, NoDataLost + `: n1 of g3 starts to serve shard %d, but %s is "v", and should be "v+"`},
		"the retry records are missing": {func(w *world) {
			w.referee.truth[w.i].Apply(kv.Command{Op: kv.OpGet, Key: w.key, ClientID: 6, Seq: 1})
			w.change(shard.OpJoin, 3)
			say(w, 1, adopt(1, w.newest()))
			say(w, 3, adopt(3, w.one))
			say(w, 3, adopt(3, w.newest()))
			say(w, 1, group.Command{Stop: id(w)})
			say(w, 3, piece(w))
		}, NoDataLost + ": n1 of g3 starts to serve shard %d, but it does not know the clients' latest requests (it knows of 1 clients, and should of 2)"},
		"the copy is deleted too early": {func(w *world) {
			w.change(shard.OpJoin, 3)
			say(w, 1, adopt(1, w.newest()))
			say(w, 1, group.Command{Stop: id(w)})
			say(w, 1, group.Command{Drop: id(w)})
		}, NoDataLost + ": n1 of g1 deletes its copy of shard %d (%s), but no other group has all of it"},
		"a request is carried out twice": {func(w *world) {
			w.referee.truth[w.i].Apply(put(w.key, 2).KV)
			say(w, 1, put(w.key, 2))
		}, NoDataLost + ": n1 of g1 carried out c5's put(%s, \"w\") and got that the key was there, but a store that has everything says that it had done so before"},
		"a group with data is shut down": {func(w *world) { w.referee.shutDown(w.groups[0]) },
			NoDataLost + ": g1 is shut down because the shard controller said that it can be, but it still has shard 0"},
		"a group is shut down too early": {func(w *world) {
			w.change(shard.OpJoin, 3)
			say(w, 1, adopt(1, w.newest()))
			w.referee.shutDown(w.groups[2])
		}, NoDataLost + ": g3 is shut down because the shard controller said that it can be, but g1 still needs its answer about shard"},
	} {
		w := ready()
		tc.do(w)
		var got []string
		for _, v := range w.Violations() {
			got = append(got, v.Property+": "+v.Detail)
		}
		want := tc.want
		switch strings.Count(want, "%") {
		case 1:
			if strings.Contains(want, "%s") {
				want = fmt.Sprintf(want, w.key)
			} else {
				want = fmt.Sprintf(want, w.i)
			}
		case 2:
			if strings.Contains(want, "%s") {
				want = fmt.Sprintf(want, w.i, w.key)
			} else {
				want = fmt.Sprintf(want, w.i, w.i)
			}
		}
		if want == "" && len(got) > 0 || want != "" && (len(got) == 0 || !strings.HasPrefix(got[0], want)) {
			t.Errorf("%s: the referee said\n  %s\nwant\n  %s", name, strings.Join(got, "\n  "), want)
		}
	}

	// A node that answers a read from a shard that it does not serve.
	w := ready()
	g := w.groups[1].sim
	w.referee.answering(2, g, g.nodes[0], group.Command{KV: kv.Command{Op: kv.OpGet, Key: w.key, ClientID: 5}}, nil)
	if v := w.Violations(); len(v) != 1 || v[0].Property != ShardOwnership || !strings.Contains(v[0].Detail, "does not serve shard") {
		t.Errorf("a read from somebody else's shard: %v", v)
	}
	// A shard that nobody has.
	w = ready()
	if lost := w.LostData(); lost != "" {
		t.Errorf("nothing is lost, but the referee says: %s", lost)
	}
	w.referee.truth[w.i].Apply(put("something else", 7).KV)
	if lost := w.LostData(); !strings.Contains(lost, fmt.Sprintf("no group has all of shard %d", w.i)) {
		t.Errorf("a write is missing, but the referee says %q", lost)
	}
}

// TestShardedParts checks what a sharded run says about its parts.
func TestShardedParts(t *testing.T) {
	s := mustNewSharded(t, ShardedConfig(2))
	s.Run(ShardedTicks)
	clusters := s.Clusters()
	if len(clusters) != 4 || clusters[0].Controller(1) == nil && clusters[0].Controller(2) == nil && clusters[0].Controller(3) == nil {
		t.Fatalf("%d clusters, want a shard controller and 3 data groups", len(clusters))
	}
	var sum Stats
	events := 0
	for i, c := range clusters {
		sum.addCluster(c.Stats())
		events += len(c.Events())
		if i > 0 && (c.History() != nil || c.ControllerHistory() != nil) {
			t.Errorf("g%d has a history of its own: a client's operation may have needed several groups", i)
		}
		for id := uint64(1); id <= 3; id++ {
			if _, up := c.Status(id); up && (c.Group(id) != nil) != (i > 0) || c.Store(id) != nil {
				t.Errorf("cluster %d, n%d is the wrong kind of cluster", i, id)
			}
		}
	}
	st := s.Stats()
	if st.Crashes != sum.Crashes || st.Sent != sum.Sent || st.Configs != sum.Configs || st.Partitions <= sum.Partitions || st.Crashes == 0 || st.Configs == 0 {
		t.Errorf("stats %+v do not add up to %+v and what happened in between", st, sum)
	}
	if h := s.History(); len(h) != st.Ops || st.Ops < 40 {
		t.Errorf("%d operations in the history, %d counted", len(h), st.Ops)
	}
	if events >= len(s.Events()) {
		t.Errorf("%d events in all, %d of them in the clusters: the clients did nothing", len(s.Events()), events)
	}
	keys := 0
	for _, data := range s.Data() {
		keys += len(data)
	}
	if keys == 0 {
		t.Error("no group stores anything")
	}
	if v := s.Violations(); len(v) != 0 {
		t.Error(v[0])
	}
}
