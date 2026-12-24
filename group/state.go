package group

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// WrongGroupError is the answer to a request for a key in a shard that the
// group does not own. The request was not carried out, and never will be by
// this group while it stays on this configuration. The client should read
// the configuration again and ask the shard's owner.
type WrongGroupError struct {
	Shard int
	// Owner is the group that owns the shard, according to Config.
	Owner shard.GroupID
	// Config is the number of the configuration the group serves by, or 0
	// if it has none yet.
	Config uint64
}

func (e *WrongGroupError) Error() string {
	if e.Config == 0 {
		return "wrong group: this group has no configuration yet, so it owns no shards"
	}
	return fmt.Sprintf("wrong group: shard %d belongs to group %d in configuration %d", e.Shard, e.Owner, e.Config)
}

// State is what every server of a data group holds: the group's part of the
// data, and the configuration that says which part that is. It carries out
// a key-value command only if the group owns the key's shard; otherwise it
// answers with a WrongGroupError.
//
// A group starts without a configuration, and owns nothing. It takes the
// first one it is given (Command.Adopt) and stays on it: see shard.InUse.
//
// State is a replica.StateMachine. It is not safe for concurrent use, apart
// from its kv.Store.
type State struct {
	id     shard.GroupID // which group this is; NoGroup before the first configuration
	config shard.Config  // number 0 before the first configuration
	store  *kv.Store
	bugs   bugs.Set // planted bugs; zero in correct code
}

// NewState returns the state of a group with no configuration and no data.
func NewState() *State {
	return &State{config: shard.NewHistory()[0], store: kv.NewStore()}
}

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

// Config returns the configuration the group serves by. Its number is 0 if
// it has none yet.
func (s *State) Config() shard.Config { return s.config.Clone() }

// ConfigNum returns the number of that configuration.
func (s *State) ConfigNum() uint64 { return s.config.Num }

// Store returns the group's data.
func (s *State) Store() *kv.Store { return s.store }

// check returns a WrongGroupError if the group does not own key's shard.
func (s *State) check(key string) error {
	i := shard.Of(key)
	owner := s.config.Shards[i]
	if s.config.Num != 0 && owner == s.id || s.bugs.Has(bugs.ServeUnowned) { // planted bug (h) skips the check
		return nil
	}
	return &WrongGroupError{Shard: i, Owner: owner, Config: s.config.Num}
}

// Apply carries out a committed command.
//
// Whether the group owns a key is decided here, when the command's turn in
// the log comes, so all servers of the group decide the same. A request
// that is refused with a WrongGroupError leaves no trace: in particular it
// is not remembered as this client's latest request, because the client
// will send it again, under the same number, to another group, or to this
// one once it has a configuration.
func (s *State) Apply(cmd Command) (kv.Result, error) {
	if err := cmd.Validate(); err != nil {
		return kv.Result{}, err
	}
	if a := cmd.Adopt; a != nil {
		if s.config.Num == 0 {
			s.id, s.config = a.Group, a.Config.Clone()
		}
		return kv.Result{}, nil
	}
	if err := s.check(cmd.KV.Key); err != nil {
		return kv.Result{}, err
	}
	return s.store.Apply(cmd.KV)
}

// Read answers a GET. It leaves no trace in the client's session: reads
// change nothing, so a retried GET can simply run again.
func (s *State) Read(cmd Command) (kv.Result, error) {
	if !cmd.ReadOnly() {
		return kv.Result{}, fmt.Errorf("%w: not a read", ErrInvalidCommand)
	}
	if err := s.check(cmd.KV.Key); err != nil {
		return kv.Result{}, err
	}
	return s.store.Apply(kv.Command{Op: kv.OpGet, Key: cmd.KV.Key})
}

// ReadOnly reports whether cmd changes nothing, so that Read can answer it.
func (s *State) ReadOnly(cmd Command) bool { return cmd.ReadOnly() }

// Encode returns cmd as it is stored in the log. It refuses invalid
// commands and, so that they don't fill the log, commands for a shard that
// this server already knows another group owns. (Refusing is always safe,
// even if the server is behind: the client asks again. Apply has the last
// word on what is carried out.)
func (s *State) Encode(cmd Command) ([]byte, error) {
	if cmd.Adopt == nil && s.config.Num != 0 {
		if err := cmd.Validate(); err != nil {
			return nil, err
		}
		if err := s.check(cmd.KV.Key); err != nil {
			return nil, err
		}
	}
	return cmd.MarshalBinary()
}

// Decode reads back what Encode wrote.
func (s *State) Decode(data []byte) (Command, error) {
	var cmd Command
	err := cmd.UnmarshalBinary(data)
	return cmd, err
}

// Hash returns a fingerprint of the whole state. Two states that applied
// the same commands in the same order have the same hash.
func (s *State) Hash() uint64 {
	h := fnv.New64a()
	h.Write(s.appendHead(nil))
	h.Write(binary.LittleEndian.AppendUint64(nil, s.store.Hash()))
	return h.Sum64()
}

// ErrBadSnapshot is returned (wrapped) by Restore for data that is not a
// snapshot made by Snapshot.
var ErrBadSnapshot = errors.New("group: bad snapshot")

// snapshotMagic starts every snapshot, followed by the format version.
const (
	snapshotMagic   = "QSG"
	snapshotVersion = 1
)

// Snapshot returns the whole state, encoded so that Restore rebuilds
// exactly the same one. Equal states give equal bytes.
//
// Layout:
//
//	"QSG" version
//	the group's ID (a uvarint)
//	the length (a uvarint) and bytes of the encoded configuration
//	the snapshot of the key-value store
func (s *State) Snapshot() []byte {
	b := append([]byte(snapshotMagic), snapshotVersion)
	return append(s.appendHead(b), s.store.Snapshot()...)
}

// appendHead encodes everything but the data.
func (s *State) appendHead(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(s.id))
	cfg, _ := s.config.MarshalBinary() // never fails
	b = binary.AppendUvarint(b, uint64(len(cfg)))
	return append(b, cfg...)
}

// Restore replaces the whole state with a snapshot made by Snapshot. On
// error the state is left as it was.
func (s *State) Restore(snapshot []byte) error {
	rest, ok := bytes.CutPrefix(snapshot, append([]byte(snapshotMagic), snapshotVersion))
	if !ok {
		return fmt.Errorf("%w: wrong header or version", ErrBadSnapshot)
	}
	id, n := binary.Uvarint(rest)
	if n <= 0 {
		return fmt.Errorf("%w: missing or malformed group ID", ErrBadSnapshot)
	}
	rest = rest[n:]
	size, n := binary.Uvarint(rest)
	if n <= 0 || size > uint64(len(rest)-n) {
		return fmt.Errorf("%w: the configuration is cut short", ErrBadSnapshot)
	}
	rest = rest[n:]
	var cfg shard.Config
	if err := cfg.UnmarshalBinary(rest[:size]); err != nil {
		return fmt.Errorf("%w: %w", ErrBadSnapshot, err)
	}
	if (cfg.Num == 0) != (id == 0) {
		return fmt.Errorf("%w: group %d with configuration %d", ErrBadSnapshot, id, cfg.Num)
	}
	// The store checks its own part, and changes only if all of it is good.
	if err := s.store.Restore(rest[size:]); err != nil {
		return fmt.Errorf("%w: %w", ErrBadSnapshot, err)
	}
	s.id, s.config = shard.GroupID(id), cfg
	return nil
}
