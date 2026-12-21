package demo

import (
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
)

func start(t *testing.T, seed int64) *Session {
	t.Helper()
	s, err := New(seed)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// until steps until cond holds, checking every State on the way.
func until(t *testing.T, s *Session, what string, seconds int, cond func(State) bool) State {
	t.Helper()
	var st State
	for range seconds * TicksPerSecond {
		s.Step()
		if st = s.State(); cond(st) {
			return st
		}
	}
	t.Fatalf("%s: did not happen within %d seconds; last headline %q", what, seconds, st.Headline)
	return st
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func hasLeader(st State) bool { return st.Leader != 0 }
func answered(st State) bool  { return st.Op != nil && st.Op.Done }

func requirePass(t *testing.T, s *Session) {
	t.Helper()
	if r := s.Check(); !r.Pass || r.Violations != 0 || r.Operations == 0 {
		t.Fatalf("check: %+v, want a pass with at least one operation", r)
	}
}

// The page's promise: Raft visibly working within seconds of opening it.
func TestFirstLeaderComesQuickly(t *testing.T) {
	until(t, start(t, DefaultSeed), "first leader", 5, hasLeader)
}

func TestKillLeaderAndRestart(t *testing.T) {
	s := start(t, 1)
	if err := s.KillLeader(); err == nil {
		t.Error("KillLeader succeeded with no leader")
	}
	if err := s.Restart(0); err == nil {
		t.Error("Restart succeeded with nothing down")
	}
	first := until(t, s, "leader", 10, hasLeader)
	must(t, s.Put("color", "blue"))
	until(t, s, "put", 10, answered)

	must(t, s.KillLeader())
	st := s.State()
	if n := st.Nodes[first.Leader-1]; n.Up || n.Role != "down" || st.Leader != 0 {
		t.Fatalf("after the kill: node %+v, leader %d", n, st.Leader)
	}
	if err := s.Kill(first.Leader); err == nil {
		t.Error("killed a dead node")
	}
	second := until(t, s, "new leader", 15, hasLeader)
	if second.Nodes[second.Leader-1].Term <= first.Nodes[first.Leader-1].Term {
		t.Error("the new leader's term is not higher")
	}
	must(t, s.Get("color"))
	if op := until(t, s, "get", 10, answered).Op; !op.Found || op.Output != "blue" {
		t.Errorf("after the leader died, read %+v, want blue", op)
	}

	must(t, s.Restart(0))
	until(t, s, "the old leader catching up", 15, func(st State) bool {
		n := st.Nodes[first.Leader-1]
		return n.Up && n.Role == "follower" && n.Commit >= second.Nodes[second.Leader-1].Commit
	})
	requirePass(t, s)
}

func TestCutAndHeal(t *testing.T) {
	s := start(t, 2)
	if err := s.Heal(); err == nil {
		t.Error("healed a whole network")
	}
	old := until(t, s, "leader", 10, hasLeader).Leader
	must(t, s.Cut())
	if err := s.Cut(); err == nil {
		t.Error("cut a network that was already cut")
	}
	st := s.State()
	if len(st.Cut) != 2 || (st.Cut[0] != old && st.Cut[1] != old) {
		t.Fatalf("cut %v, want the leader n%d and one other", st.Cut, old)
	}
	if !strings.Contains(st.Headline, "can't reach a majority") {
		t.Errorf("headline %q", st.Headline)
	}
	blocked := false
	until(t, s, "a leader on the majority side", 15, func(st State) bool {
		for _, m := range st.Messages {
			blocked = blocked || m.Blocked
		}
		return hasLeader(st) && st.Leader != st.Cut[0] && st.Leader != st.Cut[1]
	})
	if !blocked {
		t.Error("no message was shown as blocked by the cut")
	}
	must(t, s.Put("k", "v")) // works on the majority side
	until(t, s, "put during the cut", 20, answered)
	must(t, s.Heal())
	if s.State().Cut != nil {
		t.Error("still cut after Heal")
	}
	until(t, s, "one leader again", 15, func(st State) bool {
		return hasLeader(st) && st.Nodes[old-1].Term == st.Nodes[st.Leader-1].Term
	})
	requirePass(t, s)
}

// With three nodes down there is no majority: the request must wait, not
// fail or be answered wrongly, and go through once a node is back.
func TestNoMajorityWaits(t *testing.T) {
	s := start(t, 3)
	until(t, s, "leader", 10, hasLeader)
	for id := range uint64(3) {
		must(t, s.Kill(id+1))
	}
	must(t, s.Put("k", "v"))
	if err := s.Get("k"); err == nil {
		t.Error("a second request at once was accepted")
	}
	for range 30 * TicksPerSecond {
		s.Step()
	}
	st := s.State()
	if st.Op.Done || st.Leader != 0 || !strings.Contains(st.Headline, "No majority") {
		t.Fatalf("with 2 of 5 nodes: op %+v, leader %d, headline %q", st.Op, st.Leader, st.Headline)
	}
	if r := s.Check(); r.Waiting == 0 || !r.Pass {
		t.Errorf("check: %+v, want a pass with an operation waiting", r)
	}
	must(t, s.Restart(0))
	if st := s.State(); !st.Nodes[0].Up {
		t.Error("Restart(0) did not pick the node down the longest")
	}
	until(t, s, "the waiting put", 30, answered)
	requirePass(t, s)
}

func TestBadInput(t *testing.T) {
	s := start(t, 1)
	for name, err := range map[string]error{
		"empty key":    s.Put("", "v"),
		"long key":     s.Get(strings.Repeat("k", maxInput+1)),
		"long value":   s.Put("k", strings.Repeat("v", maxInput+1)),
		"kill n0":      s.Kill(0),
		"kill n6":      s.Kill(6),
		"restart n6":   s.Restart(6),
		"restart up":   s.Restart(1),
		"heal nothing": s.Heal(),
	} {
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	must(t, s.Put("k", "")) // an empty value is fine
}

// A visitor pressing every button at random, for 20 visitors: the cluster
// must stay correct, recover when everything is repaired, and every State
// must be drawable.
func TestRandomVisitors(t *testing.T) {
	for seed := range int64(20) {
		s := start(t, seed)
		rng := rand.New(rand.NewPCG(uint64(seed), 1))
		for tick := range 120 * TicksPerSecond {
			s.Step()
			if rng.IntN(30) == 0 {
				switch rng.IntN(8) {
				case 0:
					_ = s.KillLeader()
				case 1:
					_ = s.Kill(1 + rng.Uint64N(nodes))
				case 2, 3:
					_ = s.Restart(0)
				case 4:
					_ = s.Cut()
				case 5:
					_ = s.Heal()
				case 6:
					_ = s.Put("k0", "mine")
				case 7:
					_ = s.Get("k0")
				}
			}
			if tick%4 == 0 { // often enough, and four times faster
				checkState(t, s.State())
			}
		}
		_ = s.Heal()
		for s.Restart(0) == nil {
		}
		until(t, s, "recovery", 30, func(st State) bool {
			return hasLeader(st) && s.Check().Waiting == 0
		})
		requirePass(t, s)
	}
}

func checkState(t *testing.T, st State) {
	t.Helper()
	if len(st.Nodes) != nodes || st.Headline == "" || st.Detail == "" {
		t.Fatalf("incomplete state: %+v", st)
	}
	for _, n := range st.Nodes {
		if len(n.Log) > logWindow {
			t.Fatalf("n%d shows %d log cells", n.ID, len(n.Log))
		}
		for i, c := range n.Log {
			if c.Index != st.LogFirst+uint64(i) || c.Snapshot != (c.Index <= n.Snapshot) || (c.Term == 0) != c.Snapshot {
				t.Fatalf("n%d cell %d is wrong: %+v", n.ID, i, c)
			}
		}
	}
	for _, m := range st.Messages {
		if m.Kind == "" || m.At <= st.Tick {
			t.Fatalf("tick %d: bad message %+v", st.Tick, m)
		}
	}
	if _, err := json.Marshal(st); err != nil {
		t.Fatal(err)
	}
}

func TestSameSeedAndActionsSameRun(t *testing.T) {
	run := func() string {
		s := start(t, 9)
		var all strings.Builder
		for i := range 1200 {
			s.Step()
			switch i {
			case 300:
				_ = s.KillLeader()
			case 500:
				_ = s.Cut()
			case 700:
				_ = s.Put("a", "b")
			}
			b, _ := json.Marshal(s.State())
			all.Write(b)
		}
		return all.String()
	}
	if run() != run() {
		t.Error("two runs with the same seed and actions differ")
	}
}

// The check on the page must be able to fail. With a planted bug (leaders
// answer reads without checking that they still lead) a cut-off leader
// gives an old value, and the check must say so.
func TestCheckCatchesStaleReads(t *testing.T) {
	cfg := newConfig(4)
	cfg.Bugs = bugs.StaleRead
	cfg.NoCheckQuorum = true // or the cut-off leader steps down too soon
	cfg.OpRate = 0
	s, err := newSession(cfg)
	must(t, err)
	old := until(t, s, "leader", 10, hasLeader).Leader
	must(t, s.Put("k", "old"))
	until(t, s, "first put", 10, answered)
	// Another client writes through the new leader while the visitor's
	// client still talks to the old one.
	must(t, s.Cut())
	other := s.sim.AddClient()
	until(t, s, "new leader", 15, func(st State) bool { return hasLeader(st) && st.Leader != old })
	visitor := s.visitor
	s.visitor = other
	for i := range 20 { // until its write reaches the new leader
		must(t, s.Put("k", strings.Repeat("new", i+1)))
		until(t, s, "second put", 30, answered)
		if n := s.State().Nodes[s.State().Leader-1]; n.Commit >= 3 {
			break
		}
	}
	s.visitor = visitor
	must(t, s.Get("k"))
	op := until(t, s, "stale get", 10, answered).Op
	if op.Output != "old" {
		t.Fatalf("the planted bug did not cause a stale read: got %q", op.Output)
	}
	if r := s.Check(); r.Pass || len(r.BadKeys) != 1 || r.BadKeys[0] != "k" {
		t.Fatalf("check: %+v, want a failure on key k", r)
	}
}
