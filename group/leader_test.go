package group

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gopal089/quorum/shard"
)

// TestFollower walks a new group's leader through its questions to the
// shard controller.
func TestFollower(t *testing.T) {
	reg := shard.NewRegistry()
	do := func(cmd shard.Command) {
		t.Helper()
		if _, err := reg.Do(cmd); err != nil {
			t.Fatal(err)
		}
	}
	s := NewState()
	f := new(Follower)
	// ask puts the follower's next question to the controller and gives the
	// group what comes of it. It returns the question.
	ask := func() string {
		t.Helper()
		q, ok := f.Next(3, s.View())
		if !ok {
			return "nothing"
		}
		res, err := reg.Do(q)
		if err != nil {
			return q.String() + ": " + err.Error()
		}
		if cmd, _ := f.Heard(3, q, res); cmd != nil {
			mustApply(t, s, *cmd)
			return fmt.Sprintf("%v: start %v", q, cmd.Adopt.Start)
		}
		return q.String()
	}
	expect := func(want ...string) {
		t.Helper()
		for _, w := range want {
			if got := ask(); got != w {
				t.Fatalf("the leader asked %q, want %q (at %v)", got, w, s.Config())
			}
		}
	}

	expect("groups()", "groups()") // nobody knows group 3 yet
	do(join(1, 2))
	do(join(4))
	expect("groups()")
	do(join(3))
	expect("groups()", "query(2): start true", "finish(g3, 2)", "query(3): start false")
	if s.Settled() {
		t.Fatal("setup: group 3 got no shards")
	}
	expect("nothing", "nothing")
	for _, a := range s.View().Arrivals { // empty shards arrive
		all := NewStateWithShard().Snapshot()
		mustApply(t, s, Command{Piece: &Piece{MoveID: a.MoveID, From: a.From, To: 3, Sum: fingerprint(all), Total: uint64(len(all)), Data: all}})
	}
	const wait = "query(4): shard: no such configuration: asked for 4, the newest is 3"
	expect("finish(g3, 3)", wait, wait)

	// The next leader does not know what the last one has reported.
	f = new(Follower)
	expect("finish(g3, 3)", wait)
	do(join(5, 6))
	expect("query(4): start false")

	// The very first configuration is not one to start at: its shards come
	// from nobody, so the group simply has them.
	reg, s, f = shard.NewRegistry(), NewState(), new(Follower)
	do(join(3, 4))
	expect("groups()", "query(1): start false", "finish(g3, 1)", "query(2): shard: no such configuration: asked for 2, the newest is 1")
	if s.View().Serving != 32 {
		t.Errorf("group 3 serves %d shards", s.View().Serving)
	}

	// Its servers are lost with all their data, and somebody starts new ones.
	// The group must not come back as one without data.
	s, f = NewState(), new(Follower)
	expect("groups()")
	q, _ := f.Next(3, s.View())
	res, err := reg.Do(q)
	if err != nil {
		t.Fatal(err)
	}
	cmd, _ := f.Heard(3, q, res)
	if _, err := s.Encode(*cmd); err == nil || !strings.Contains(err.Error(), "is its data lost?") {
		t.Errorf("%v led to %+v, which gives %v; want an error about lost data", q, cmd, err)
	}
}

// NewStateWithShard returns the store of an empty shard.
func NewStateWithShard() interface{ Snapshot() []byte } {
	s := NewState()
	s.adopt(&Adoption{Group: 1, Config: shard.Config{Num: 1, Shards: [shard.Count]shard.GroupID{1}, Groups: map[shard.GroupID][]string{1: {"a"}}}})
	return s.Shard(0)
}

// TestHandover checks each decision of the old owner's leader.
func TestHandover(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	s := groupsAt(t, h, 1, 1, 2)[1]
	i, _ := movedShard(t, h, 2, 1, 3)
	mustApply(t, s, put(keyIn(i, 0), "some value"))
	mustApply(t, s, adopt(1, h[2]))
	id := MoveID{Config: 2, Shard: i}
	move := func() Move {
		t.Helper()
		m, ok := findMove(s, id)
		if !ok {
			t.Fatal("there is nothing to hand over")
		}
		return m
	}
	total := uint64(len(move().encode()))
	const size = 16

	h1 := new(Handover)
	type step struct {
		what    string
		receipt *Receipt // what the new owner said, if anything
		stopped bool
		send    *Piece
		propose *Command
	}
	question := func(sum, total uint64) *Piece { return &Piece{MoveID: id, From: 1, To: 3, Sum: sum, Total: total} }
	run := func(ho *Handover, steps ...step) {
		t.Helper()
		for _, st := range steps {
			if st.receipt != nil {
				ho.Heard(*st.receipt)
			}
			if st.stopped {
				mustApply(t, s, Command{Stop: &id})
			}
			send, propose := ho.Next(move(), size)
			if !reflect.DeepEqual(send, st.send) || !reflect.DeepEqual(propose, st.propose) {
				t.Fatalf("%s: send %+v and propose %+v, want %+v and %+v", st.what, send, propose, st.send, st.propose)
			}
		}
	}
	// It has said so before, about another shard: that is as good as an answer.
	run(&Handover{Reached: 1}, step{what: "it was not ready for another shard", send: question(0, 0)})
	run(&Handover{Reached: 2}, step{what: "it was ready for another shard", propose: &Command{Stop: &id}})
	run(h1,
		step{what: "at first", send: question(0, 0)},
		step{what: "nobody answered", send: question(0, 0)},
		step{what: "the new owner is behind", receipt: &Receipt{Config: 1}, send: question(0, 0)},
		step{what: "it is ready", receipt: &Receipt{Config: 2}, propose: &Command{Stop: &id}},
		step{what: "the log is slow", propose: &Command{Stop: &id}},
	)
	mustApply(t, s, Command{Stop: &id})
	all := move().encode()
	sum := fingerprint(all)
	piece := func(from, to uint64) *Piece {
		p := question(sum, total)
		p.Offset, p.Data = from, all[from:min(to, total)]
		return p
	}
	run(h1,
		step{what: "it has stopped", send: piece(0, size)},
		step{what: "the answer got lost", send: piece(0, size)},
		step{what: "the first piece is there", receipt: &Receipt{Config: 2, Next: size}, send: piece(size, 2*size)},
		step{what: "the new owner lost what it had", receipt: &Receipt{Config: 2}, send: piece(0, size)},
		step{what: "almost done", receipt: &Receipt{Config: 2, Next: total - 3}, send: piece(total-3, total)},
	)
	// The leader crashes. The next one asks first, and goes on where the last
	// one was.
	h2 := &Handover{Reached: 2}
	run(h2,
		step{what: "a new leader does not know what is there already", send: question(sum, total)},
		step{what: "it hears how far the shard is", receipt: &Receipt{Config: 2, Next: 5}, send: piece(5, 5+size)},
		step{what: "all is there", receipt: &Receipt{Config: 2, Done: true}, propose: &Command{Drop: &id}},
		step{what: "the new owner has gone on", receipt: &Receipt{Config: 3, Done: true}, propose: &Command{Drop: &id}},
		step{what: "an answer that makes no sense", receipt: &Receipt{Config: 2, Next: total + 5}, send: piece(total, total)},
	)

	// Another group claims to have a shard that this one is still serving.
	s = groupsAt(t, h, 1, 1, 2)[1]
	mustApply(t, s, adopt(1, h[2]))
	run(new(Handover), step{what: "it cannot have it", receipt: &Receipt{Config: 2, Done: true}})
}

// TestGroupsFollowARandomController plays a whole sharded Quorum without
// Raft: each group is a single State, whose leader forgets everything now and
// then, and which sometimes starts again from its snapshot. Questions,
// pieces and answers get lost, come twice, or come late, and groups join and
// leave all the time. Clients append to keys, and send every request again
// and again until it is answered, to whatever group they think is the right
// one. In the end every request must have been carried out exactly once, in
// the order in which each client sent them.
func TestGroupsFollowARandomController(t *testing.T) {
	const groupCount, clientCount = 4, 4
	total, elsewhere, moved := 0, 0, 0
	for seed := range uint64(60) {
		rng := rand.New(rand.NewPCG(seed, 77))
		w := newSmallWorld(rng, groupCount, clientCount)
		for range 6000 {
			w.step(t, true)
		}
		for n := 0; !w.done(); n++ {
			if n > 60_000 {
				t.Fatalf("seed %d: the groups are stuck: %s", seed, w)
			}
			w.step(t, false)
		}
		w.check(t, seed)
		total, elsewhere, moved = total+w.answered, elsewhere+w.recognised, moved+w.moved
	}
	if total < 5000 || elsewhere < 100 || moved < 1000 {
		t.Fatalf("only %d requests were answered, %d of them as retries by another group than the one that carried them out, and %d shards with data moved; the test shows little",
			total, elsewhere, moved)
	}
	t.Logf("%d requests answered; %d of them were carried out by one group and recognised by another; %d shards with data moved", total, elsewhere, moved)
}

// smallWorld is a sharded Quorum for TestGroupsFollowARandomController.
type smallWorld struct {
	rng     *rand.Rand
	reg     *shard.Registry
	groups  map[shard.GroupID]*smallGroup
	clients []*smallClient
	late    []func() // messages that arrive some other time

	answered, recognised, moved int
	seq                         uint64
}

type smallGroup struct {
	state     *State
	follower  *Follower
	handovers map[MoveID]*Handover
}

type smallClient struct {
	id, seq uint64
	key     string
	group   shard.GroupID // where it sends its request next
	carried shard.GroupID // the group that carried it out
	sent    map[string][]uint64
}

func newSmallWorld(rng *rand.Rand, groups, clients int) *smallWorld {
	w := &smallWorld{rng: rng, reg: shard.NewRegistry(), groups: make(map[shard.GroupID]*smallGroup)}
	for id := range shard.GroupID(groups) {
		w.groups[id+1] = &smallGroup{state: NewState(), follower: new(Follower), handovers: make(map[MoveID]*Handover)}
	}
	for i := range clients {
		w.clients = append(w.clients, &smallClient{id: uint64(i + 1), sent: make(map[string][]uint64)})
	}
	return w
}

// step lets one random thing happen.
func (w *smallWorld) step(t *testing.T, chaos bool) {
	t.Helper()
	id := shard.GroupID(1 + w.rng.IntN(len(w.groups)))
	g := w.groups[id]
	switch w.rng.IntN(10) {
	case 0:
		if w.rng.IntN(25) == 0 && chaos {
			w.seq++
			cmd := join(id)
			if _, there := w.reg.Newest().Groups[id]; there {
				cmd = leave(id)
			}
			w.reg.Do(cmd) // it may be refused
		}
	case 1:
		if !chaos {
			return
		}
		if w.rng.IntN(2) == 0 { // a new leader
			g.follower, g.handovers = new(Follower), make(map[MoveID]*Handover)
			return
		}
		again := NewState()
		if err := again.Restore(g.state.Snapshot()); err != nil {
			t.Fatal(err)
		}
		g.state = again
	case 2, 3:
		q, ok := g.follower.Next(id, g.state.View())
		if !ok {
			return
		}
		if res, err := w.reg.Do(q); err == nil {
			w.deliver(chaos, func() {
				if cmd, _ := g.follower.Heard(id, q, res); cmd != nil {
					mustApply(t, g.state, *cmd)
				}
			})
		}
	case 4, 5, 6:
		w.handOver(t, g, chaos)
	case 7:
		if n := len(w.late); n > 0 {
			i := w.rng.IntN(n)
			arrive := w.late[i]
			w.late = slices.Delete(w.late, i, i+1)
			arrive()
		}
	default:
		w.ask(t, w.clients[w.rng.IntN(len(w.clients))], chaos)
	}
}

// deliver lets a message arrive now, later, twice, or never.
func (w *smallWorld) deliver(chaos bool, arrive func()) {
	if !chaos {
		arrive()
		return
	}
	switch w.rng.IntN(8) {
	case 0: // lost
	case 1:
		w.late = append(w.late, arrive)
	case 2:
		w.late = append(w.late, arrive)
		arrive()
	default:
		arrive()
	}
}

// handOver goes on with some of the shards that g has to hand over.
func (w *smallWorld) handOver(t *testing.T, g *smallGroup, chaos bool) {
	t.Helper()
	moves := g.state.View().Moves
	if len(moves) == 0 {
		return
	}
	w.rng.Shuffle(len(moves), func(i, j int) { moves[i], moves[j] = moves[j], moves[i] })
	for _, m := range moves[:min(8, len(moves))] {
		w.handOverOne(t, g, m, chaos)
	}
}

func (w *smallWorld) handOverOne(t *testing.T, g *smallGroup, m Move, chaos bool) {
	t.Helper()
	ho := g.handovers[m.MoveID]
	if ho == nil {
		ho = new(Handover)
		g.handovers[m.MoveID] = ho
	}
	send, propose := ho.Next(m, 40)
	if propose != nil {
		hadData := propose.Drop != nil && g.state.Shard(m.Shard).Len() > 0
		mustApply(t, g.state, *propose)
		if hadData && g.state.Shard(m.Shard) == nil {
			w.moved++
		}
	}
	if send != nil {
		w.deliver(chaos, func() {
			to := w.groups[m.To].state
			res := mustApply(t, to, Command{Piece: send})
			w.deliver(chaos, func() { ho.Heard(res.Receipt) })
		})
	}
}

// ask lets a client go on with its request, or start a new one.
func (w *smallWorld) ask(t *testing.T, c *smallClient, chaos bool) {
	t.Helper()
	if c.key == "" {
		if !chaos {
			return
		}
		c.seq++
		c.key, c.carried = fmt.Sprintf("k%d", w.rng.IntN(12)), shard.NoGroup
		c.group = shard.GroupID(1 + w.rng.IntN(len(w.groups)))
		c.sent[c.key] = append(c.sent[c.key], c.seq)
	}
	id, seq, key := c.group, c.seq, c.key
	w.deliver(chaos, func() {
		res, err := w.groups[id].state.Apply(appendTo(key, fmt.Sprintf("%d.%d;", c.id, seq), c.id, seq))
		if err == nil && !res.KV.Duplicate && c.seq == seq {
			c.carried = id
		}
		w.deliver(chaos, func() {
			if c.seq != seq || c.key == "" {
				return // it has its answer already
			}
			switch wrong, _ := err.(*WrongGroupError); {
			case err == nil:
				w.answered++
				if res.KV.Duplicate && c.carried != id {
					w.recognised++
				}
				c.key = ""
			case wrong == nil:
				t.Fatalf("client %d got %v for request %d, its latest", c.id, err, seq)
			case wrong.Config == 0:
				c.group = shard.GroupID(1 + w.rng.IntN(len(w.groups)))
			default:
				c.group = wrong.Owner
			}
		})
	})
}

// done reports whether every group has finished the newest configuration and
// every client has its answer.
func (w *smallWorld) done() bool {
	newest := w.reg.Newest().Num
	if newest == 0 {
		return true
	}
	for _, g := range w.groups {
		if v := g.state.View(); v.Config.Num != newest && v.Group != shard.NoGroup || !v.Settled() {
			return false
		}
	}
	return !slices.ContainsFunc(w.clients, func(c *smallClient) bool { return c.key != "" })
}

// check looks at every key: it must be in the one group that owns it, with
// everything that was appended to it.
func (w *smallWorld) check(t *testing.T, seed uint64) {
	t.Helper()
	newest := w.reg.Newest()
	for n := range 12 {
		key := fmt.Sprintf("k%d", n)
		owner := newest.Shards[shard.Of(key)]
		value := ""
		for id, g := range w.groups {
			res, err := g.state.Read(get(key))
			if (err == nil) != (id == owner && owner != shard.NoGroup) {
				t.Fatalf("seed %d: group %d is asked for %s of group %d: %v", seed, id, key, owner, err)
			}
			if err == nil {
				value = string(res.KV.Value)
			}
		}
		got := make(map[uint64][]uint64)
		for _, token := range strings.Split(strings.TrimSuffix(value, ";"), ";") {
			var client, seq uint64
			if _, err := fmt.Sscanf(token, "%d.%d", &client, &seq); err == nil {
				got[client] = append(got[client], seq)
			}
		}
		for _, c := range w.clients {
			if !slices.Equal(got[c.id], c.sent[key]) {
				t.Fatalf("seed %d: %s has requests %v of client %d, want %v\n%s", seed, key, got[c.id], c.id, c.sent[key], w)
			}
		}
	}
}

func (w *smallWorld) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v", w.reg.Newest())
	for id := shard.GroupID(1); int(id) <= len(w.groups); id++ {
		v := w.groups[id].state.View()
		fmt.Fprintf(&b, "\n  group %d is at configuration %d, serves %d shards, hands over %d and waits for %d", id, v.Config.Num, v.Serving, len(v.Moves), len(v.Arrivals))
	}
	return b.String()
}
