package group

import (
	"encoding/binary"
	"hash/fnv"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// View describes a State at one moment. Unlike the State itself, it can be
// used by any goroutine.
type View struct {
	Group  shard.GroupID // shard.NoGroup before the first configuration
	Config shard.Config  // number 0 before the first one; not to be changed
	// Serving is the number of shards that the group answers for.
	Serving int
	// Moves are the shards that the group still has to hand over, and
	// Arrivals the ones that it waits for, by shard number. Once both are
	// empty, the group can go to the next configuration.
	Moves    []Move
	Arrivals []Arrival

	stores []*kv.Store // of all shards that the group has
}

// Arrival is a shard that a group waits for.
type Arrival struct {
	MoveID
	From shard.GroupID
	// Received is how many bytes are here, of Total; both are 0 before the
	// first piece.
	Received, Total uint64
}

// Move is a shard that a group has to hand over to another one.
type Move struct {
	MoveID
	From, To shard.GroupID
	Servers  []string // of the new owner
	// Stopped says that the group does not serve the shard any more.
	Stopped bool

	store *kv.Store
	bugs  bugs.Set
}

// View returns a description of s as it is now.
func (s *State) View() View {
	v := View{Group: s.id, Config: s.config}
	for i := range s.slots {
		sl, id := &s.slots[i], MoveID{Config: s.config.Num, Shard: i}
		if s.Serves(i) {
			v.Serving++
		}
		if sl.store != nil {
			v.stores = append(v.stores, sl.store)
		}
		switch sl.phase {
		case leaving, stopped:
			to := s.config.Shards[i]
			v.Moves = append(v.Moves, Move{MoveID: id, From: s.id, To: to, Servers: s.config.Groups[to],
				Stopped: sl.phase == stopped, store: sl.store, bugs: s.bugs})
		case arriving:
			v.Arrivals = append(v.Arrivals, Arrival{MoveID: id, From: sl.from, Received: uint64(len(sl.data)), Total: sl.total})
		}
	}
	return v
}

// Settled reports whether nothing has to move any more because of the
// configuration the group is at.
func (v View) Settled() bool { return len(v.Moves)+len(v.Arrivals) == 0 }

// Keys returns how many keys the group stores, including those of shards
// that it has not finished handing over.
func (v View) Keys() int {
	n := 0
	for _, store := range v.stores {
		n += store.Len()
	}
	return n
}

// Sessions returns how many clients the group remembers the latest request
// of, added up over its shards: each shard remembers its own.
func (v View) Sessions() int {
	n := 0
	for _, store := range v.stores {
		n += store.Sessions()
	}
	return n
}

// Hash returns a fingerprint of the data that the group stores.
func (v View) Hash() uint64 {
	h := fnv.New64a()
	for _, store := range v.stores {
		h.Write(binary.LittleEndian.AppendUint64(nil, store.Hash()))
	}
	return h.Sum64()
}
