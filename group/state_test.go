package group

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

var _ replica.StateMachine[Command, Result] = (*State)(nil)

func TestServesOnlyItsShards(t *testing.T) {
	h := history(t, join(1, 2, 3))
	cfg := h[1]
	groups := groupsAt(t, h, 1, 1, 2, 3)
	served := make(map[shard.GroupID]int)
	for i := range 500 {
		key := fmt.Sprintf("user:%d", i)
		owner := cfg.Shards[shard.Of(key)]
		for id, s := range groups {
			for _, cmd := range []Command{put(key, "v"), appendTo(key, "+", 7, uint64(i+1)), get(key), {KV: kv.Command{Op: kv.OpDelete, Key: key}}} {
				_, applyErr := s.Apply(cmd)
				_, encodeErr := s.Encode(cmd)
				errs := []error{applyErr, encodeErr}
				if cmd.ReadOnly() {
					_, readErr := s.Read(cmd)
					errs = append(errs, readErr)
				}
				for _, err := range errs {
					var wrong *WrongGroupError
					switch {
					case id == owner && err != nil:
						t.Fatalf("group %d refused %v %s, which it owns: %v", id, cmd.KV.Op, key, err)
					case id != owner && !errors.As(err, &wrong):
						t.Fatalf("group %d did not refuse %v %s of group %d: %v", id, cmd.KV.Op, key, owner, err)
					case id != owner && *wrong != WrongGroupError{Shard: shard.Of(key), Owner: owner, Config: 1}:
						t.Fatalf("group %d said %+v about shard %d of group %d", id, wrong, shard.Of(key), owner)
					}
				}
			}
			if id == owner {
				served[id]++
			}
		}
	}
	for id, s := range groups {
		if served[id] < 100 {
			t.Errorf("group %d served %d of 500 keys; the keys are not spread", id, served[id])
		}
		if n := s.View().Keys(); n != 0 {
			t.Errorf("group %d has %d keys left after they were all deleted", id, n)
		}
	}
}

func TestServesNothingWithoutAConfiguration(t *testing.T) {
	s := NewState()
	if s.ID() != shard.NoGroup || s.Config().Num != 0 || !s.Settled() {
		t.Fatalf("a new state is group %d with %v", s.ID(), s.Config())
	}
	for _, cmd := range []Command{put("k", "v"), get("k")} {
		_, applyErr := s.Apply(cmd)
		_, encodeErr := s.Encode(cmd)
		for _, err := range []error{applyErr, encodeErr} {
			var wrong *WrongGroupError
			if !errors.As(err, &wrong) || wrong.Config != 0 || !strings.Contains(err.Error(), "no configuration yet") {
				t.Errorf("%v before the first configuration: %v", cmd.KV.Op, err)
			}
		}
	}
	if s.View().Keys() != 0 {
		t.Error("a refused PUT was carried out")
	}
}

// TestFollowsConfigurationsInOrder offers a group configurations it must not
// go to: ones that are too new or too old, and the next one while shards
// still have to move.
func TestFollowsConfigurationsInOrder(t *testing.T) {
	h := history(t, join(1, 2), join(3), leave(2), join(2))
	groups := groupsAt(t, h, 1, 1, 2, 3)
	one := groups[1]
	unchanged := func(why string, cmd Command) {
		t.Helper()
		before, version := one.Hash(), one.Version()
		mustApply(t, one, cmd)
		if one.Hash() != before || one.Version() != version {
			t.Fatalf("group 1 is at %v after it was offered %s", one.Config(), why)
		}
	}
	unchanged("configuration 1 again", adopt(1, h[1]))
	unchanged("configuration 3 before 2", adopt(1, h[3]))
	unchanged("another group's configuration", adopt(2, h[2]))
	unchanged("configuration 0's successor as a new group", start(9, h[1]))

	mustApply(t, one, adopt(1, h[2]))
	if one.Config().Num != 2 || one.Settled() {
		t.Fatalf("after configuration 2: %v, settled: %v", one.Config(), one.Settled())
	}
	unchanged("configuration 3 while it still has to hand over shards", adopt(1, h[3]))
	moves := one.View().Moves
	for i, m := range moves {
		mustApply(t, groups[3], adopt(3, h[2]))
		handOver(t, one, groups[3], m.MoveID, 100)
		if i < len(moves)-1 {
			unchanged("configuration 3 with some shards left", adopt(1, h[3]))
		}
	}
	mustApply(t, one, adopt(1, h[3])) // now it gets group 2's shards
	if one.Config().Num != 3 || one.Settled() || len(one.View().Moves) != 0 || len(one.View().Arrivals) == 0 {
		t.Fatalf("after configuration 3: %+v", one.View())
	}
	unchanged("configuration 4 while it still waits for shards", adopt(1, h[4]))

	// A group that is not in a configuration goes through it as well.
	two := groups[2]
	mustApply(t, two, adopt(2, h[2]))
	settle(t, map[shard.GroupID]*State{2: two, 3: groups[3]})
	mustApply(t, groups[3], adopt(3, h[3]))
	mustApply(t, two, adopt(2, h[3]))
	if v := two.View(); v.Settled() || v.Serving != h[2].Owned()[2] || len(v.Moves) != v.Serving {
		t.Fatalf("group 2 after its leave: serving %d, handing over %d", v.Serving, len(v.Moves))
	}
	settle(t, groups)
	if v := two.View(); !v.Settled() || v.Serving != 0 || v.Config.Num != 3 {
		t.Fatalf("group 2 after it has handed over everything: %+v", v)
	}
	mustApply(t, two, adopt(2, h[4]))
	if v := two.View(); len(v.Arrivals) != h[4].Owned()[2] || v.Serving != 0 {
		t.Fatalf("group 2 after it has joined again: %+v", v)
	}
}

// TestNewGroupStarts starts groups that have no data. They may start where
// they own nothing, and nowhere else.
func TestNewGroupStarts(t *testing.T) {
	h := history(t, join(1, 2), leave(2), join(3), join(2))
	for num, id := range map[int]shard.GroupID{1: 3, 2: 2, 3: 2} {
		s := NewState()
		mustApply(t, s, start(id, h[num]))
		if s.ID() != id || s.Config().Num != uint64(num) || !s.Settled() || s.View().Serving != 0 {
			t.Errorf("group %d started at configuration %d: %+v", id, num, s.View())
		}
		before := s.Hash()
		mustApply(t, s, start(id, h[num])) // a second leader does the same
		mustApply(t, s, start(id+7, h[num]))
		if s.Hash() != before {
			t.Errorf("group %d started twice", id)
		}
		mustApply(t, s, adopt(id, h[num+1]))
		if got, want := len(s.View().Arrivals), h[num+1].Owned()[id]; got != want {
			t.Errorf("group %d waits for %d shards in configuration %d, want %d", id, got, num+1, want)
		}
	}
	// Group 2 was in configuration 1. If it starts there without any data,
	// something is very wrong: it must not serve empty shards.
	if _, err := NewState().Apply(start(2, h[1])); !errors.Is(err, ErrInvalidCommand) || !strings.Contains(err.Error(), "owns 32 shards there: is its data lost?") {
		t.Errorf("group 2 started without the data that it should have: %v", err)
	}
	s := NewState()
	mustApply(t, s, adopt(2, h[2]))
	if s.ID() != shard.NoGroup {
		t.Error("a new group went to configuration 2 as if it had been in configuration 1")
	}
}

// TestOneShardMoves follows a single shard from its old owner to its new
// one, and checks at every step who serves it, and what the others say.
func TestOneShardMoves(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	groups := groupsAt(t, h, 1, 1, 2, 3)
	one, three := groups[1], groups[3]
	i, stays := movedShard(t, h, 2, 1, 3)
	key, other := keyIn(i, 0), keyIn(stays, 0)
	id := MoveID{Config: 2, Shard: i}

	seq := uint64(0)
	written := ""
	// check writes to the shard, which exactly one group may accept (or
	// nobody), and to a shard that does not move.
	check := func(when string, server *State, refusals map[*State]WrongGroupError) {
		t.Helper()
		seq++
		token := fmt.Sprintf("%d;", seq)
		for id, s := range groups {
			res, err := s.Apply(appendTo(key, token, 9, seq))
			if s == server {
				if err != nil || res.KV.Duplicate || !s.Serves(i) {
					t.Fatalf("%s: group %d does not serve shard %d: %+v, %v", when, id, i, res, err)
				}
				written += token
				if res, err := s.Read(get(key)); err != nil || string(res.KV.Value) != written {
					t.Fatalf("%s: group %d reads %q, %v; want %q", when, id, res.KV.Value, err, written)
				}
				continue
			}
			var wrong *WrongGroupError
			if want := refusals[s]; !errors.As(err, &wrong) || *wrong != want || s.Serves(i) {
				t.Fatalf("%s: group %d says %v, want %v", when, id, err, &want)
			}
		}
		if res, err := one.Apply(appendTo(other, token, 9, seq)); err != nil || res.KV.Duplicate {
			t.Fatalf("%s: shard %d, which does not move, does not work: %+v, %v", when, stays, res, err)
		}
	}
	at := func(owner shard.GroupID, num uint64) WrongGroupError {
		return WrongGroupError{Shard: i, Owner: owner, Config: num}
	}
	arriving := WrongGroupError{Shard: i, Owner: 1, Config: 1, Arriving: true}
	two := groups[2]

	check("in configuration 1", one, map[*State]WrongGroupError{two: at(1, 1), three: at(1, 1)})
	mustApply(t, one, adopt(1, h[2]))
	check("when only group 1 has configuration 2", one, map[*State]WrongGroupError{two: at(1, 1), three: at(1, 1)})
	mustApply(t, three, adopt(3, h[2]))
	mustApply(t, two, adopt(2, h[2]))
	check("when all have configuration 2", one, map[*State]WrongGroupError{two: at(3, 2), three: arriving})
	mustApply(t, one, Command{Stop: &id})
	check("when group 1 has stopped", nil, map[*State]WrongGroupError{one: at(3, 2), two: at(3, 2), three: arriving})
	size := len(one.Shard(i).Snapshot())
	if n := handOver(t, one, three, id, size/2); n != 3 && n != 2 {
		t.Fatalf("%d bytes arrived in %d pieces of %d", size, n, size/2)
	}
	check("when it has arrived", three, map[*State]WrongGroupError{one: at(3, 2), two: at(3, 2)})
	if one.Shard(i) != nil {
		t.Error("the old owner still has a copy")
	}
	// Client 9's latest request was carried out by group 3. The ones before
	// were carried out by group 1, and group 3 knows them all the same.
	if res := mustApply(t, three, appendTo(key, fmt.Sprintf("%d;", seq), 9, seq)); !res.KV.Duplicate {
		t.Error("a retried request was carried out again")
	}
	if _, err := three.Apply(appendTo(key, "1;", 9, 1)); !errors.Is(err, kv.ErrStaleRequest) {
		t.Errorf("an old request of the same client: %v, want ErrStaleRequest", err)
	}
	elsewhere := at(3, 2)
	for want, e := range map[string]*WrongGroupError{
		fmt.Sprintf("wrong group: shard %d is on its way here from group 1, and has not arrived yet", i): &arriving,
		fmt.Sprintf("wrong group: shard %d belongs to group 3 in configuration 2", i):                    &elsewhere,
	} {
		if e.Error() != want {
			t.Errorf("a refusal reads %q, want %q", e, want)
		}
	}
}

// TestRetriesAreRecognisedAfterAMove loses the answers to requests of three
// kinds right before their shard moves. The clients retry at the new owner.
func TestRetriesAreRecognisedAfterAMove(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	groups := groupsAt(t, h, 1, 1, 2, 3)
	i, _ := movedShard(t, h, 2, 1, 3)
	log, fresh, big := keyIn(i, 0), keyIn(i, 1), keyIn(i, 2)
	mustApply(t, groups[1], put(big, strings.Repeat("x", kv.MaxValueSize)))

	requests := []Command{appendTo(log, "once;", 5, 4), {KV: kv.Command{Op: kv.OpDelete, Key: fresh, ClientID: 6, Seq: 1}}, appendTo(big, "y", 7, 2)}
	type answer struct {
		res Result
		err string
	}
	ask := func(s *State, cmd Command) answer {
		res, err := s.Apply(cmd)
		if err != nil {
			return answer{res, err.Error()}
		}
		return answer{res, ""}
	}
	var first []answer
	for _, cmd := range requests {
		first = append(first, ask(groups[1], cmd))
	}
	if first[2].err == "" {
		t.Fatal("setup: a value of more than 1 MiB was accepted")
	}
	mustApply(t, groups[1], adopt(1, h[2]))
	mustApply(t, groups[3], adopt(3, h[2]))
	mustApply(t, groups[1], stop(2, i))
	// This one comes too late for group 1, and must leave no trace there: the
	// client sends it to group 3, under the same number.
	late := appendTo(log, "late;", 8, 1)
	if _, err := groups[1].Apply(late); err == nil {
		t.Fatal("group 1 took a request after it had stopped")
	}
	handOver(t, groups[1], groups[3], MoveID{2, i}, MaxPieceSize)

	for n, cmd := range requests {
		want := first[n]
		want.res.KV.Duplicate = true
		if got := ask(groups[3], cmd); !reflect.DeepEqual(got, want) {
			t.Errorf("request %d again, at the new owner: %+v, want %+v", n, got, want)
		}
	}
	if res := mustApply(t, groups[3], late); res.KV.Duplicate {
		t.Error("the refused request counts as carried out")
	}
	if res := mustApply(t, groups[3], get(log)); string(res.KV.Value) != "once;late;" {
		t.Errorf("%s = %q", log, res.KV.Value)
	}
}

// TestPieces sends a shard in every wrong way there is before the right one.
func TestPieces(t *testing.T) {
	h := history(t, join(1, 2), join(3), join(4))
	groups := groupsAt(t, h, 1, 1, 2, 3, 4)
	i, stays := movedShard(t, h, 2, 1, 3)
	for n := range 5 {
		mustApply(t, groups[1], appendTo(keyIn(i, n), strings.Repeat("v", 40), 3, uint64(n+1)))
	}
	mustApply(t, groups[1], adopt(1, h[2]))
	mustApply(t, groups[1], stop(2, i))
	m, _ := findMove(groups[1], MoveID{2, i})
	all := m.encode()
	total := uint64(len(all))
	piece := func(from, to int) Piece {
		return Piece{MoveID: m.MoveID, From: 1, To: 3, Sum: fingerprint(all), Total: total, Offset: uint64(from), Data: all[from:to]}
	}
	three := groups[3]
	offer := func(what string, p Piece, want Receipt, changes bool) {
		t.Helper()
		before := three.Hash()
		if got := mustApply(t, three, Command{Piece: &p}).Receipt; got != want {
			t.Fatalf("%s: receipt %+v, want %+v", what, got, want)
		}
		if changed := three.Hash() != before; changed != changes {
			t.Fatalf("%s: the state changed: %v, want %v", what, changed, changes)
		}
		// Whoever asks learns the same, and that never changes anything.
		q := p
		q.Data, q.Offset = nil, 0
		if res, err := three.Read(Command{Piece: &q}); err != nil || res.Receipt != want {
			t.Fatalf("%s: the question after it was answered with %+v, %v; want %+v", what, res.Receipt, err, want)
		}
	}
	refuse := func(what string, p Piece, want string) {
		t.Helper()
		before := three.Hash()
		_, applyErr := three.Apply(Command{Piece: &p})
		p.Data = nil
		_, readErr := three.Read(Command{Piece: &p})
		for _, err := range []error{applyErr, readErr} {
			if !errors.Is(err, ErrNotForUs) || !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: %v, want ErrNotForUs with %q", what, err, want)
			}
		}
		if three.Hash() != before {
			t.Fatalf("%s: a refused piece changed the state", what)
		}
	}

	if res := mustApply(t, NewState(), Command{Piece: new(piece(0, 10))}); res.Receipt != (Receipt{}) {
		t.Errorf("a new group took a piece: %+v", res.Receipt)
	}
	offer("before configuration 2", piece(0, 10), Receipt{Config: 1}, false)
	mustApply(t, three, adopt(3, h[2]))
	offer("not the first piece", piece(10, 20), Receipt{Config: 2}, false)
	offer("the first piece", piece(0, 10), Receipt{Config: 2, Next: 10}, true)
	offer("the first piece again", piece(0, 10), Receipt{Config: 2, Next: 10}, false)
	offer("a gap", piece(20, 30), Receipt{Config: 2, Next: 10}, false)
	offer("an overlap", piece(5, 15), Receipt{Config: 2, Next: 10}, false)
	offer("the second piece", piece(10, 25), Receipt{Config: 2, Next: 25}, true)

	// The old owner's new leader writes the same data in another way.
	other := append([]byte("something else entirely"), all...)
	otherPiece := func(from, to int) Piece {
		p := piece(0, 1)
		p.Sum, p.Total, p.Offset, p.Data = fingerprint(other), uint64(len(other)), uint64(from), other[from:to]
		return p
	}
	offer("the middle of another snapshot", otherPiece(25, 30), Receipt{Config: 2}, false)
	offer("the start of another snapshot", otherPiece(0, 30), Receipt{Config: 2, Next: 30}, true)
	offer("the first snapshot again", piece(25, 30), Receipt{Config: 2}, false)
	// That other snapshot is not one, so the group starts again.
	offer("the rest of the other snapshot", otherPiece(30, len(other)), Receipt{Config: 2}, true)
	damaged := piece(0, len(all))
	damaged.Data = bytes.Clone(damaged.Data)
	damaged.Data[30] ^= 1
	offer("a damaged shard", damaged, Receipt{Config: 2}, false)

	wrong := piece(0, 10)
	wrong.To = 4
	refuse("a piece for group 4", wrong, "it is for group 4, and this is group 3")
	wrong = piece(0, 10)
	wrong.From = 2
	refuse("a piece from group 2", wrong, "comes from group 1, not from group 2")
	wrong = piece(0, 10)
	wrong.Shard = stays
	refuse("a shard that does not move", wrong, fmt.Sprintf("shard %d belongs to group 1 in configuration 2", stays))

	if three.Serves(i) || three.Shard(i) != nil {
		t.Fatal("group 3 serves the shard before it has arrived")
	}
	offer("everything at once", piece(0, len(all)), Receipt{Config: 2, Done: true}, true)
	if !three.Serves(i) || three.Shard(i).Hash() != groups[1].Shard(i).Hash() {
		t.Fatal("the shard has arrived, but it is not the same")
	}
	mustApply(t, three, put(keyIn(i, 0), "new"))
	offer("the first piece, much later", piece(0, 10), Receipt{Config: 2, Done: true}, false)

	settle(t, groups)
	mustApply(t, groups[2], adopt(2, h[2]))
	settle(t, groups)
	mustApply(t, three, adopt(3, h[3]))
	if three.Config().Num != 3 {
		t.Fatalf("setup: group 3 is at %v", three.Config())
	}
	offer("a piece from configuration 2 in configuration 3", piece(0, 10), Receipt{Config: 3, Done: true}, false)
}

// TestLateCommands applies the commands that move shards at the wrong time:
// in another configuration, or when the shard is in another phase. A leader
// that lost its job can have left such commands in the log.
func TestLateCommands(t *testing.T) {
	h := history(t, join(1, 2), join(3), leave(2))
	groups := groupsAt(t, h, 1, 1, 2, 3)
	i, stays := movedShard(t, h, 2, 1, 3)
	one := groups[1]
	unchanged := func(when string, cmds ...Command) {
		t.Helper()
		for _, cmd := range cmds {
			before, version := one.Hash(), one.Version()
			mustApply(t, one, cmd)
			if one.Hash() != before || one.Version() != version {
				t.Fatalf("%s: %+v changed the state", when, cmd)
			}
		}
	}
	unchanged("in configuration 1", stop(2, i), drop(2, i))
	mustApply(t, one, adopt(1, h[2]))
	unchanged("while it is served", drop(2, i), stop(3, i), stop(2, stays), drop(2, stays))
	mustApply(t, one, stop(2, i))
	unchanged("after it has stopped", stop(2, i), drop(3, i))
	mustApply(t, one, drop(2, i))
	unchanged("after it is gone", stop(2, i), drop(2, i))
}

func TestReadLeavesNoTrace(t *testing.T) {
	h := history(t, join(1))
	s := groupsAt(t, h, 1, 1)[1]
	mustApply(t, s, put("k", "v"))
	hash := s.Hash()
	cmd := get("k")
	cmd.KV.ClientID, cmd.KV.Seq = 5, 1
	if res, err := s.Read(cmd); err != nil || string(res.KV.Value) != "v" {
		t.Fatalf("Read = %+v, %v", res, err)
	}
	if s.Hash() != hash {
		t.Error("Read changed the state")
	}
	for _, cmd := range []Command{put("k", "w"), adopt(1, h[1]), stop(2, 5), drop(2, 5), get(""),
		{Piece: &Piece{MoveID: MoveID{2, 5}, From: 1, To: 2, Total: 1, Data: []byte("x")}}} {
		if _, err := s.Read(cmd); err == nil {
			t.Errorf("Read carried out %+v", cmd)
		}
	}
}

func TestView(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	groups := groupsAt(t, h, 1, 1, 2, 3)
	one, three := groups[1], groups[3]
	i, _ := movedShard(t, h, 2, 1, 3)
	for n := range 20 {
		one.Apply(appendTo(keyIn(n*3, 0), "v", uint64(n%4+1), uint64(n+1)))
	}
	keys, sessions := one.View().Keys(), one.View().Sessions()
	if keys < 5 || sessions < keys {
		t.Fatalf("setup: %d keys and %d sessions", keys, sessions)
	}
	hash := one.View().Hash()
	mustApply(t, one, adopt(1, h[2]))
	mustApply(t, three, adopt(3, h[2]))
	mustApply(t, one, stop(2, i))
	v := one.View()
	if v.Group != 1 || v.Config.Num != 2 || v.Serving != 31 || v.Keys() != keys || v.Sessions() != sessions || v.Hash() != hash || v.Settled() || len(v.Arrivals) != 0 {
		t.Errorf("the old owner's view: %+v", v)
	}
	if len(v.Moves) != 10 || h[2].Owned()[3] != 21 {
		t.Fatalf("group 1 has to hand over %d shards of the %d that move", len(v.Moves), h[2].Owned()[3])
	}
	for _, m := range v.Moves {
		if m.Config != 2 || m.From != 1 || m.To != 3 || m.Servers[0] != "http://g3:1" || m.Stopped != (m.Shard == i) {
			t.Errorf("shard %d: %+v", m.Shard, m)
		}
	}
	mustApply(t, three, Command{Piece: &Piece{MoveID: MoveID{2, i}, From: 1, To: 3, Sum: 5, Total: 100, Data: []byte("abc")}})
	v = three.View()
	if v.Serving != 0 || len(v.Arrivals) != 21 || v.Settled() || v.Keys() != 0 {
		t.Errorf("the new owner's view: %+v", v)
	}
	for _, a := range v.Arrivals {
		want := Arrival{MoveID: MoveID{2, a.Shard}, From: h[1].Shards[a.Shard]}
		if a.Shard == i {
			want.Received, want.Total = 3, 100
		}
		if a != want {
			t.Errorf("shard %d: %+v, want %+v", a.Shard, a, want)
		}
	}
	// A view stays as it is when the state goes on.
	before := one.View()
	settle(t, map[shard.GroupID]*State{1: one, 3: three})
	if len(before.Moves) != 10 || before.Serving != 31 || !one.View().Settled() {
		t.Error("an old view has changed")
	}
}

// busyStates returns states with shards in every phase, with data, clients'
// requests and a saved error.
func busyStates(t testing.TB) map[string]*State {
	t.Helper()
	h := history(t, join(4, 7), join(5))
	groups := groupsAt(t, h, 1, 4, 7, 5)
	for i := range 60 {
		for _, s := range groups {
			s.Apply(appendTo(fmt.Sprintf("k%d", i%25), fmt.Sprintf("%d;", i), uint64(1+i%3), uint64(i+1))) // most are refused
		}
	}
	if v := groups[7].View(); v.Keys() < 5 || v.Sessions() < 5 {
		t.Fatalf("setup: %d keys, %d sessions", v.Keys(), v.Sessions())
	}
	out := map[string]*State{"new": NewState(), "settled": groups[4]}
	for _, id := range []shard.GroupID{7, 5} {
		mustApply(t, groups[id], adopt(id, h[2]))
	}
	moves := groups[7].View().Moves
	for n, m := range moves[:6] {
		if n < 3 {
			mustApply(t, groups[7], Command{Stop: &m.MoveID})
			m, _ = findMove(groups[7], m.MoveID)
			all := m.encode()
			mustApply(t, groups[5], Command{Piece: &Piece{MoveID: m.MoveID, From: 7, To: 5, Sum: fingerprint(all), Total: uint64(len(all)), Data: all[:3+n%2]}})
			continue
		}
		handOver(t, groups[7], groups[5], m.MoveID, 50)
	}
	out["old owner"], out["new owner"] = groups[7], groups[5]
	for name, phases := range map[string][]phase{"old owner": {serving, leaving, stopped, absent}, "new owner": {serving, arriving, absent}} {
		for _, p := range phases {
			found := false
			for i := range out[name].slots {
				found = found || out[name].slots[i].phase == p
			}
			if !found {
				t.Fatalf("setup: the %s has no shard in phase %d", name, p)
			}
		}
	}
	return out
}

func TestSnapshotRestoresTheSameState(t *testing.T) {
	states := busyStates(t)
	for name, orig := range states {
		snap := orig.Snapshot()
		if !bytes.Equal(snap, orig.Snapshot()) {
			t.Fatalf("%s: two snapshots of the same state differ", name)
		}
		restored := groupsAt(t, history(t, join(1)), 1, 1)[1]
		mustApply(t, restored, put("old", "gone"))
		version := restored.Version()
		if err := restored.Restore(snap); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if restored.Hash() != orig.Hash() || !bytes.Equal(restored.Snapshot(), snap) || restored.Version() == version {
			t.Fatalf("%s: the restored state is a different one", name)
		}
		if a, b := orig.View(), restored.View(); a.Serving != b.Serving || a.Hash() != b.Hash() || !reflect.DeepEqual(a.Arrivals, b.Arrivals) || len(a.Moves) != len(b.Moves) {
			t.Fatalf("%s: the restored state looks different: %+v, want %+v", name, b, a)
		}
		// Both go on in the same way, whatever comes next: requests, and the
		// rest of the moves.
		var cmds []Command
		for i := range 60 {
			cmds = append(cmds, appendTo(fmt.Sprintf("k%d", i%25), "x", uint64(1+i%3), uint64(i+30))) // some stale, some duplicate, some new
		}
		for i := range shard.Count {
			cmds = append(cmds, stop(2, i))
			if m, ok := findMove(states["old owner"], MoveID{2, i}); ok {
				all := m.encode()
				cmds = append(cmds, Command{Piece: &Piece{MoveID: m.MoveID, From: 7, To: 5, Sum: fingerprint(all), Total: uint64(len(all)), Data: all}},
					Command{Piece: &Piece{MoveID: m.MoveID, From: 7, To: 5, Sum: fingerprint(all), Total: uint64(len(all)), Offset: 3, Data: all[3:]}})
			}
			cmds = append(cmds, drop(2, i))
		}
		for i := range 60 {
			cmds = append(cmds, appendTo(fmt.Sprintf("k%d", i%25), "y", uint64(1+i%3), uint64(i+80)))
		}
		for _, cmd := range cmds {
			r1, err1 := orig.Apply(cmd)
			r2, err2 := restored.Apply(cmd)
			if !reflect.DeepEqual(r1, r2) || fmt.Sprint(err1) != fmt.Sprint(err2) {
				t.Fatalf("%s: %+v: the original says %+v, %v; the restored one %+v, %v", name, cmd, r1, err1, r2, err2)
			}
		}
		if restored.Hash() != orig.Hash() || orig.Hash() == fingerprint(nil) {
			t.Fatalf("%s: the two states drifted apart after the same commands", name)
		}
	}
}

func TestHashSeesEveryPart(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	i, _ := movedShard(t, h, 2, 1, 3)
	at := func(cmds ...Command) *State {
		s := NewState()
		for _, cmd := range cmds {
			mustApply(t, s, cmd)
		}
		return s
	}
	three := []Command{start(3, h[1]), adopt(3, h[2])}
	piece := func(sum, total uint64, data string) Command {
		return Command{Piece: &Piece{MoveID: MoveID{2, i}, From: 1, To: 3, Sum: sum, Total: total, Data: []byte(data)}}
	}
	seen := map[uint64]string{NewState().Hash(): "nothing"}
	for name, s := range map[string]*State{
		"group 1":               at(adopt(1, h[1])),
		"group 2":               at(adopt(2, h[1])),
		"another configuration": at(adopt(1, history(t, join(1, 3))[1])),
		"with a key":            at(adopt(1, h[1]), put(keyIn(i, 0), "v")),
		"with a request":        at(adopt(1, h[1]), Command{KV: kv.Command{Op: kv.OpPut, Key: keyIn(i, 0), Value: []byte("v"), ClientID: 1, Seq: 1}}),
		"leaving":               at(adopt(1, h[1]), adopt(1, h[2])),
		"stopped":               at(adopt(1, h[1]), adopt(1, h[2]), stop(2, i)),
		"handed over":           at(adopt(1, h[1]), adopt(1, h[2]), stop(2, i), drop(2, i)),
		"arriving":              at(three...),
		"a piece is here":       at(append(three, piece(1, 9, "a"))...),
		"another piece":         at(append(three, piece(1, 9, "b"))...),
		"of something else":     at(append(three, piece(2, 9, "a"))...),
		"of something longer":   at(append(three, piece(1, 10, "a"))...),
	} {
		if twin, ok := seen[s.Hash()]; ok {
			t.Errorf("%q and %q have the same hash", name, twin)
		}
		seen[s.Hash()] = name
	}
}

func TestRestoreRejectsBadSnapshots(t *testing.T) {
	states := busyStates(t)
	good := states["old owner"].Snapshot()
	h := history(t, join(1, 2), join(3))
	head := func(id byte, cfg shard.Config, shards byte) []byte {
		data, err := cfg.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return append(appendBytes([]byte{'Q', 'S', 'G', 2, id}, data), shards)
	}
	empty := kv.NewStore().Snapshot()
	// owned are the slots of group 1 in configuration 1, from shard `from` on.
	owned := func(from int) []byte {
		var b []byte
		for i, owner := range h[1].Shards {
			if owner == 1 && i >= from {
				b = appendBytes(append(b, byte(i), byte(serving)), empty)
			}
		}
		return b
	}
	first := func(p phase, rest ...byte) []byte { // shard 0, which group 1 owns
		return append(append(head(1, h[1], 32), 0, byte(p)), append(rest, owned(1)...)...)
	}
	for name, tc := range map[string]struct {
		data []byte
		want string
	}{
		"empty":                  {nil, "cut short"},
		"key-value snapshot":     {kv.NewStore().Snapshot(), "wrong header"},
		"version 1":              {append([]byte("QSG\x01"), good[4:]...), "unknown version 1"},
		"no group ID":            {good[:4], "group ID"},
		"cut in configuration":   {good[:20], "cut short"},
		"cut in the data":        {good[:len(good)-1], "cut short"},
		"extra byte":             {append(bytes.Clone(good), 0), "1 unexpected bytes"},
		"ID, no configuration":   {head(9, h[0], 0), "group 9 with configuration 0"},
		"configuration, no ID":   {head(0, h[1], 0), "group 0 with configuration 1"},
		"shards without a group": {append(head(0, h[0], 1), append([]byte{3, byte(serving), byte(len(empty))}, empty...)...), "group 0 has shard 3 in phase 1"},
		"a shard is missing":     {append(head(1, h[1], 31), owned(1)...), "group 1 has shard 0 in phase 0, but it belongs to group 1"},
		"a shard too many": {append(append(head(1, h[1], 33), owned(0)...), append([]byte{63, byte(serving), byte(len(empty))}, empty...)...),
			"group 1 has shard 63 in phase 1, but it belongs to group 2"},
		"leaves without reason": {first(leaving, append([]byte{byte(len(empty))}, empty...)...), "shard 0 in phase 2, but it belongs to group 1"},
		"twice":                 {append(append(head(1, h[1], 33), owned(0)...), append([]byte{5, byte(serving), byte(len(empty))}, empty...)...), "shard 5 is not where it belongs"},
		"shard 64":              {append(head(1, h[1], 1), 64, byte(serving)), "shard 64 is not where it belongs"},
		"unknown phase":         {first(9), "unknown phase 9"},
		"absent, but listed":    {first(absent), "unknown phase 0"},
		"no store":              {first(serving, 2, 'Q', 'K'), "kv: bad snapshot"},
		"from nobody":           {first(arriving, 0, 0, 0, 0), "0 of 0 bytes from group 0"},
		"more than all":         {first(arriving, 2, 7, 1, 2, 'a', 'b'), "2 of 1 bytes from group 2"},
		"all, but still coming": {first(arriving, 2, 7, 2, 2, 'a', 'b'), "2 of 2 bytes from group 2"},
	} {
		s := busyStates(t)["settled"]
		before, version := s.Hash(), s.Version()
		if err := s.Restore(tc.data); !errors.Is(err, ErrBadSnapshot) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Restore = %v, want ErrBadSnapshot with %q", name, err, tc.want)
		}
		if s.Hash() != before || s.Version() != version {
			t.Errorf("%s: a failed Restore changed the state", name)
		}
	}
	// The hand-made pieces above are right except for the one thing wrong
	// with each: put together correctly, they are accepted.
	for name, ok := range map[string][]byte{
		"serving":  append(head(1, h[1], 32), owned(0)...),
		"arriving": first(arriving, 2, 7, 3, 2, 'a', 'b'),
		"nothing":  head(0, h[0], 0),
	} {
		if err := NewState().Restore(ok); err != nil {
			t.Errorf("a correct hand-made snapshot (%s): %v", name, err)
		}
	}
}

func FuzzRestore(f *testing.F) {
	for _, s := range busyStates(f) {
		f.Add(s.Snapshot())
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewState()
		if err := s.Restore(data); err != nil {
			if !errors.Is(err, ErrBadSnapshot) {
				t.Fatalf("%v does not wrap ErrBadSnapshot", err)
			}
			return
		}
		again := NewState()
		if err := again.Restore(s.Snapshot()); err != nil || again.Hash() != s.Hash() {
			t.Fatalf("the snapshot of a restored state does not restore it: %v", err)
		}
	})
}

// TestPlantedBugs shows what each planted bug does, on the smallest example
// there is. (The simulator has to find them on its own.)
func TestPlantedBugs(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	i, _ := movedShard(t, h, 2, 1, 3)
	key := keyIn(i, 0)
	at := func(planted bugs.Set, cmds ...Command) *State {
		t.Helper()
		s := NewStateWithBugs(planted)
		for _, cmd := range cmds {
			mustApply(t, s, cmd)
		}
		return s
	}
	accepts := func(s *State, key string) bool {
		_, writeErr := s.Apply(put(key, "v"))
		_, readErr := s.Read(get(key))
		if (writeErr == nil) != (readErr == nil) {
			t.Errorf("writing says %v, but reading says %v", writeErr, readErr)
		}
		return writeErr == nil
	}
	for _, planted := range []bugs.Set{0, bugs.ServeUnowned, bugs.ServeAfterHandoff, bugs.LoseRetryRecords, bugs.DeleteTooEarly} {
		one := at(planted, adopt(1, h[1]))
		if got, want := accepts(one, keyOf(t, 2, h[1])), planted == bugs.ServeUnowned; got != want {
			t.Errorf("%v: a group serves another group's shard: %v, want %v", planted, got, want)
		}
		if err := one.Restore(one.Snapshot()); err != nil || one.bugs != planted {
			t.Errorf("a restart from a snapshot turned the planted bugs %v into %v (%v)", planted, one.bugs, err)
		}
		mustApply(t, one, appendTo(key, "x;", 4, 1))
		mustApply(t, one, adopt(1, h[2]))
		mustApply(t, one, stop(2, i))
		if got, want := accepts(at(planted, adopt(1, h[1]), adopt(1, h[2]), stop(2, i)), key), planted == bugs.ServeAfterHandoff || planted == bugs.ServeUnowned; got != want {
			t.Errorf("%v: the old owner still serves a shard after handing it over: %v, want %v", planted, got, want)
		}

		// The piece with everything in it gets lost.
		var ho Handover
		m, _ := findMove(one, MoveID{2, i})
		ho.Heard(Receipt{Config: 2})
		send, propose := ho.Next(m, MaxPieceSize)
		if send == nil || uint64(len(send.Data)) != send.Total {
			t.Fatalf("%v: the old owner sends %+v", planted, send)
		}
		if got, want := propose != nil, planted == bugs.DeleteTooEarly; got != want {
			t.Errorf("%v: the old owner deletes its copy before the new one has it: %v, want %v", planted, got, want)
		}

		three := at(planted, start(3, h[1]), adopt(3, h[2]), Command{Piece: send})
		res, err := three.Apply(appendTo(key, "x;", 4, 1))
		if err != nil {
			t.Fatalf("%v: %v", planted, err)
		}
		if got, want := res.KV.Duplicate, planted != bugs.LoseRetryRecords; got != want {
			t.Errorf("%v: the new owner recognises a retried request: %v, want %v", planted, got, want)
		}
	}
}

// TestPackageIsPure keeps group free of the clock, the network, the disk,
// random numbers and goroutines, like the other state machines.
func TestPackageIsPure(t *testing.T) {
	forbidden := []string{"time", "os", "net", "sync", "math/rand", "crypto/rand", "hash/maphash", "io", "syscall"}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			for _, bad := range forbidden {
				if path == bad || strings.HasPrefix(path, bad+"/") {
					t.Errorf("%s imports %q; group must stay pure", name, path)
				}
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if g, ok := n.(*ast.GoStmt); ok {
				t.Errorf("%s: goroutine started at %v", name, fset.Position(g.Pos()))
			}
			return true
		})
	}
}
