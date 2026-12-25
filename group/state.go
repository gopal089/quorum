package group

import (
	"errors"
	"fmt"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// WrongGroupError is the answer to a request for a key in a shard that the
// group does not serve. The request was not carried out, and left no trace:
// the client can send it to another group, or to this one again later.
//
// Owner and Config tell the client where to try next: the shard was last
// known to belong to Owner, in the configuration with the number Config.
type WrongGroupError struct {
	Shard  int
	Owner  shard.GroupID
	Config uint64 // 0 if the group has no configuration yet
	// Arriving says that this group is about to serve the shard, but does not
	// have all of it yet. Owner is then the group that the shard comes from.
	Arriving bool
}

func (e *WrongGroupError) Error() string {
	switch {
	case e.Config == 0:
		return "wrong group: this group has no configuration yet, so it owns no shards"
	case e.Arriving:
		return fmt.Sprintf("wrong group: shard %d is on its way here from group %d, and has not arrived yet", e.Shard, e.Owner)
	default:
		return fmt.Sprintf("wrong group: shard %d belongs to group %d in configuration %d", e.Shard, e.Owner, e.Config)
	}
}

// ErrNotForUs is the answer (wrapped) to a Piece that this group has no use
// for: it is meant for another group, or does not come from the shard's old
// owner. Somebody has mixed up the addresses of the servers. The sender must
// keep its copy.
var ErrNotForUs = errors.New("group: this shard is not for this group")

// Result is the answer to a Command.
type Result struct {
	KV      kv.Result // to a client's command
	Receipt Receipt   // to a Piece
}

// phase says what a group does with a shard. A shard that moves goes through
// these phases:
//
//	old owner   serving → leaving → stopped → absent
//	new owner   absent → arriving → serving
//
// The new owner gets the shard's data only once the old one has stopped, and
// the old one deletes its copy only once the new one has all of it. So there
// is always a group with the whole shard, and never two that serve it.
type phase uint8

const (
	// absent: the group has nothing to do with the shard.
	absent phase = iota
	// serving: the group has the shard and answers for its keys.
	serving
	// leaving: the shard has to go to another group. This group still answers
	// for its keys, because the other one is not ready for it yet.
	leaving
	// stopped: the group does not answer for the shard's keys any more, so
	// its copy stays as it is. It is on its way to the new owner.
	stopped
	// arriving: the shard has to come from another group, and is not all here.
	// This group does not answer for its keys yet.
	arriving
)

// slot is what a group has of one shard.
type slot struct {
	phase phase
	// store has the shard's keys, and recognises retried requests for them.
	// Every shard has one of its own, so that a shard can move with all that
	// belongs to it, and nothing else. It is nil for shards that are absent
	// or arriving.
	store *kv.Store
	// For a shard that is arriving: the group that it comes from, and what is
	// here so far, which are the first bytes of a Piece's snapshot.
	from       shard.GroupID
	sum, total uint64
	data       []byte
}

// State is what every server of a data group holds: the configuration that
// the group is at, and the shards that it has.
//
// A group follows the configurations one at a time, in order (Command.Adopt).
// A new one says which shards the group has to hand over to other groups, and
// which ones it gets from them. It goes to the next configuration only when
// all of these have moved.
//
// State is a replica.StateMachine. It is not safe for concurrent use; see
// View.
type State struct {
	id     shard.GroupID // which group this is; NoGroup before the first configuration
	config shard.Config  // number 0 before the first configuration
	slots  [shard.Count]slot

	version uint64   // see Version; not part of the replicated state
	bugs    bugs.Set // planted bugs; zero in correct code
}

// NewState returns the state of a group with no configuration and no data.
func NewState() *State { return &State{config: shard.NewHistory()[0]} }

// NewStateWithBugs returns a new state with planted bugs, for tests that
// check the test suite catches them.
func NewStateWithBugs(planted bugs.Set) *State {
	s := NewState()
	s.bugs = planted
	return s
}

// ID returns which group this is, or shard.NoGroup if it has no
// configuration yet.
func (s *State) ID() shard.GroupID { return s.id }

// Config returns the configuration that the group is at. Its number is 0 if
// it has none yet.
func (s *State) Config() shard.Config { return s.config.Clone() }

// ConfigNum returns the number of that configuration.
func (s *State) ConfigNum() uint64 { return s.config.Num }

// Serves reports whether the group answers for the keys of shard i.
func (s *State) Serves(i int) bool {
	return s.slots[i].phase == serving || s.slots[i].phase == leaving
}

// Shard returns the group's copy of shard i, or nil if it has none, or not
// all of it.
func (s *State) Shard(i int) *kv.Store { return s.slots[i].store }

// Settled reports whether all shards have moved that had to because of the
// configuration the group is at.
func (s *State) Settled() bool {
	for i := range s.slots {
		if p := s.slots[i].phase; p != absent && p != serving {
			return false
		}
	}
	return true
}

// Version changes whenever something changes that View tells about. (The
// contents of the key-value stores do not count.) It says nothing about the
// replicated state: two servers with the same state can have different ones.
func (s *State) Version() uint64 { return s.version }

// check returns a WrongGroupError if the group does not serve key's shard.
func (s *State) check(key string) error {
	i := shard.Of(key)
	sl := &s.slots[i]
	if s.Serves(i) || s.bugs.Has(bugs.ServeUnowned) ||
		sl.phase == stopped && s.bugs.Has(bugs.ServeAfterHandoff) { // planted bugs (h) and (i)
		return nil
	}
	if sl.phase == arriving {
		return &WrongGroupError{Shard: i, Owner: sl.from, Config: s.config.Num - 1, Arriving: true}
	}
	return &WrongGroupError{Shard: i, Owner: s.config.Shards[i], Config: s.config.Num}
}

// Apply carries out a committed command.
//
// Whether the group serves a key is decided here, when the command's turn in
// the log comes, so all servers of the group decide the same. A request that
// is refused with a WrongGroupError leaves no trace: in particular it is not
// remembered as this client's latest request, because the client will send
// it again, under the same number, to another group.
//
// The commands that move shards can come late, or twice: a leader proposes
// one, loses its job, and the next leader does the same again. So each of
// them names the configuration that it is about, and changes something only
// if it is that one's turn.
func (s *State) Apply(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	switch {
	case cmd.Adopt != nil:
		s.adopt(cmd.Adopt)
	case cmd.Stop != nil:
		if sl := s.moving(*cmd.Stop, leaving); sl != nil {
			sl.phase = stopped
		}
	case cmd.Drop != nil:
		if sl := s.moving(*cmd.Drop, stopped); sl != nil {
			*sl = slot{}
		}
	case cmd.Piece != nil:
		r, err := s.receive(cmd.Piece)
		return Result{Receipt: r}, err
	default:
		return s.applyKV(cmd.KV)
	}
	return Result{}, nil
}

func (s *State) applyKV(cmd kv.Command) (Result, error) {
	sl := &s.slots[shard.Of(cmd.Key)]
	if sl.store == nil && s.bugs.Has(bugs.ServeUnowned) {
		*sl = slot{phase: serving, store: kv.NewStore()} // planted bug (h): takes over any shard it is asked for
		s.version++
	}
	if err := s.check(cmd.Key); err != nil {
		return Result{}, err
	}
	res, err := sl.store.Apply(cmd)
	return Result{KV: res}, err
}

// adopt makes the group go to a configuration, if it is the next one and all
// shards have moved that had to move because of the last one.
func (s *State) adopt(a *Adoption) {
	isNew := s.id == shard.NoGroup
	switch {
	case a.Start && !isNew:
		return
	case !a.Start && (a.Config.Num != s.config.Num+1 || !s.Settled()):
		return
	case !isNew && a.Group != s.id:
		return // a server was started with another group's ID
	}
	for i := range s.slots {
		sl, was, is := &s.slots[i], s.config.Shards[i], a.Config.Shards[i]
		switch {
		case a.Start || (was == a.Group) == (is == a.Group):
			// It never had the shard and doesn't get it, or it keeps it.
		case is != a.Group:
			sl.phase = leaving
		case was == shard.NoGroup:
			*sl = slot{phase: serving, store: kv.NewStore()} // nobody had it before, so it is empty
		default:
			*sl = slot{phase: arriving, from: was}
		}
	}
	s.id, s.config = a.Group, a.Config.Clone()
	s.version++
}

// moving returns the slot of a shard that is in the given phase of the given
// move, or nil if it is not.
func (s *State) moving(id MoveID, p phase) *slot {
	sl := &s.slots[id.Shard]
	if id.Config != s.config.Num || sl.phase != p {
		return nil
	}
	s.version++
	return sl
}

// receipt says how much the group has of the shard that a piece belongs to.
func (s *State) receipt(p *Piece) (Receipt, error) {
	r := Receipt{Config: s.config.Num}
	sl := &s.slots[p.Shard]
	switch {
	case s.id != shard.NoGroup && s.id != p.To:
		return r, fmt.Errorf("%w: it is for group %d, and this is group %d", ErrNotForUs, p.To, s.id)
	case r.Config < p.Config:
		// Not there yet.
	case r.Config > p.Config:
		// It would not have gone on without the shard.
		r.Done = true
	case s.config.Shards[p.Shard] != s.id:
		return r, fmt.Errorf("%w: shard %d belongs to group %d in configuration %d", ErrNotForUs, p.Shard, s.config.Shards[p.Shard], p.Config)
	case sl.phase != arriving:
		r.Done = true
	case sl.from != p.From:
		return r, fmt.Errorf("%w: shard %d comes from group %d, not from group %d", ErrNotForUs, p.Shard, sl.from, p.From)
	case sl.sum == p.Sum && sl.total == p.Total:
		r.Next = uint64(len(sl.data))
	}
	return r, nil
}

// receive takes a piece of a shard, if it is the next one that is missing.
// With the last one the group starts to serve the shard.
func (s *State) receive(p *Piece) (Receipt, error) {
	r, err := s.receipt(p)
	if err != nil || r.Done || r.Config < p.Config || p.Offset != r.Next || len(p.Data) == 0 {
		return r, err
	}
	sl := &s.slots[p.Shard]
	if p.Offset == 0 {
		// The first piece. It also replaces what is here of another snapshot
		// of the same shard: a server with another version of Quorum may write
		// the same data in a different way.
		sl.sum, sl.total, sl.data = p.Sum, p.Total, nil
	}
	sl.data = append(sl.data, p.Data...)
	s.version++
	if uint64(len(sl.data)) == sl.total {
		store := kv.NewStore()
		if fingerprint(sl.data) == sl.sum && store.Restore(sl.data) == nil {
			*sl = slot{phase: serving, store: store}
		} else {
			sl.sum, sl.total, sl.data = 0, 0, nil // it got damaged: start again
		}
	}
	return s.receipt(p)
}

// Read answers a read-only command: a GET, or a Piece that only asks. It
// leaves no trace in the client's session: reads change nothing, so a
// retried GET can simply run again.
func (s *State) Read(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	switch {
	case !cmd.ReadOnly():
		return Result{}, fmt.Errorf("%w: not a read", ErrInvalidCommand)
	case cmd.Piece != nil:
		r, err := s.receipt(cmd.Piece)
		return Result{Receipt: r}, err
	}
	if err := s.check(cmd.KV.Key); err != nil {
		return Result{}, err
	}
	store := s.Shard(shard.Of(cmd.KV.Key))
	if store == nil {
		return Result{}, nil // planted bug (h): there is no such key, says a group that has no idea
	}
	res, err := store.Apply(kv.Command{Op: kv.OpGet, Key: cmd.KV.Key})
	return Result{KV: res}, err
}

// ReadOnly reports whether cmd changes nothing, so that Read can answer it.
func (s *State) ReadOnly(cmd Command) bool { return cmd.ReadOnly() }

// Encode returns cmd as it is stored in the log. It refuses invalid commands
// and, so that they do not fill the log, a client's commands for a shard
// that this server knows the group does not serve. (Refusing is always safe,
// even if the server is behind: the client asks again. Apply has the last
// word on what is carried out.)
func (s *State) Encode(cmd Command) ([]byte, error) {
	data, err := cmd.MarshalBinary()
	if err == nil && data[0] == formatKV {
		err = s.check(cmd.KV.Key)
	}
	return data, err
}

// Decode reads back what Encode wrote.
func (s *State) Decode(data []byte) (Command, error) {
	var cmd Command
	err := cmd.UnmarshalBinary(data)
	return cmd, err
}
