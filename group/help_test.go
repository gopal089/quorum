package group

import (
	"fmt"
	"testing"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

func join(ids ...shard.GroupID) shard.Command {
	cmd := shard.Command{Op: shard.OpJoin, Groups: make(map[shard.GroupID][]string), ClientID: 1, Seq: 1}
	for _, id := range ids {
		cmd.Groups[id] = []string{fmt.Sprintf("http://g%d:1", id)}
	}
	return cmd
}

func leave(id shard.GroupID) shard.Command {
	return shard.Command{Op: shard.OpLeave, Group: id, ClientID: 1, Seq: 1}
}

// history returns the configurations after some changes.
func history(t testing.TB, changes ...shard.Command) shard.History {
	t.Helper()
	h := shard.NewHistory()
	for _, cmd := range changes {
		next, err := h.Answer(cmd)
		if err != nil {
			t.Fatal(err)
		}
		h = append(h, next)
	}
	return h
}

func put(key, value string) Command {
	return Command{KV: kv.Command{Op: kv.OpPut, Key: key, Value: []byte(value)}}
}

func appendTo(key, value string, client, seq uint64) Command {
	return Command{KV: kv.Command{Op: kv.OpAppend, Key: key, Value: []byte(value), ClientID: client, Seq: seq}}
}

func get(key string) Command { return Command{KV: kv.Command{Op: kv.OpGet, Key: key}} }

func adopt(id shard.GroupID, cfg shard.Config) Command {
	return Command{Adopt: &Adoption{Group: id, Config: cfg}}
}

func start(id shard.GroupID, cfg shard.Config) Command {
	return Command{Adopt: &Adoption{Group: id, Config: cfg, Start: true}}
}

func stop(num uint64, i int) Command { return Command{Stop: &MoveID{Config: num, Shard: i}} }

func drop(num uint64, i int) Command { return Command{Drop: &MoveID{Config: num, Shard: i}} }

func mustApply(t testing.TB, s *State, cmd Command) Result {
	t.Helper()
	res, err := s.Apply(cmd)
	if err != nil {
		t.Fatalf("%+v: %v", cmd, err)
	}
	return res
}

// groupsAt returns the states of the given groups after they have followed
// the configurations up to number num, shards and all. All groups of these
// configurations have to be among them.
func groupsAt(t testing.TB, h shard.History, num uint64, ids ...shard.GroupID) map[shard.GroupID]*State {
	t.Helper()
	groups := make(map[shard.GroupID]*State)
	for _, id := range ids {
		groups[id] = NewState()
	}
	for _, cfg := range h[1 : num+1] {
		for id, s := range groups {
			mustApply(t, s, adopt(id, cfg))
		}
		settle(t, groups)
	}
	return groups
}

// settle hands over all shards that have to move between the groups, as
// their leaders would if nothing went wrong.
func settle(t testing.TB, groups map[shard.GroupID]*State) {
	t.Helper()
	for id, s := range groups {
		for _, m := range s.View().Moves {
			handOver(t, s, groups[m.To], m.MoveID, 7)
		}
		if len(s.View().Moves) != 0 {
			t.Fatalf("group %d still has to hand over %d shards", id, len(s.View().Moves))
		}
	}
}

// handOver hands one shard over, in pieces of the given size, and returns how
// many of them had data.
func handOver(t testing.TB, from, to *State, id MoveID, size int) int {
	t.Helper()
	var h Handover
	pieces := 0
	for range 100_000 {
		m, ok := findMove(from, id)
		if !ok {
			return pieces
		}
		send, propose := h.Next(m, size)
		if send != nil {
			if len(send.Data) > 0 {
				pieces++
			}
			h.Heard(mustApply(t, to, Command{Piece: send}).Receipt)
		}
		if propose != nil {
			mustApply(t, from, *propose)
		}
	}
	t.Fatalf("shard %d did not arrive: %+v", id.Shard, h.receipt)
	return 0
}

func findMove(s *State, id MoveID) (Move, bool) {
	for _, m := range s.View().Moves {
		if m.MoveID == id {
			return m, true
		}
	}
	return Move{}, false
}

// keyOf returns a key whose shard belongs to group id in cfg.
func keyOf(t testing.TB, id shard.GroupID, cfg shard.Config) string {
	t.Helper()
	for i := range 10_000 {
		if key := fmt.Sprintf("key%d", i); cfg.Shards[shard.Of(key)] == id {
			return key
		}
	}
	t.Fatalf("group %d owns no shard in %v", id, cfg)
	return ""
}

// keyIn returns the n-th key that is in shard i.
func keyIn(i, n int) string {
	for k := 0; ; k++ {
		if key := fmt.Sprintf("key%d", k); shard.Of(key) == i {
			if n == 0 {
				return key
			}
			n--
		}
	}
}

// movedShard returns a shard that moves from one group to another because of
// configuration num, and one that stays with the first.
func movedShard(t testing.TB, h shard.History, num uint64, from, to shard.GroupID) (moves, stays int) {
	t.Helper()
	moves, stays = -1, -1
	for i, was := range h[num-1].Shards {
		switch is := h[num].Shards[i]; {
		case was == from && is == to && moves < 0:
			moves = i
		case was == from && is == from && stays < 0:
			stays = i
		}
	}
	if moves < 0 || stays < 0 {
		t.Fatalf("configuration %d does not move a shard from group %d to group %d and leave another", num, from, to)
	}
	return moves, stays
}
