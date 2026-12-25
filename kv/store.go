package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"sync"
)

// ErrStaleRequest is returned for a request whose sequence number is lower
// than the latest one the store has seen from the same client. A correct
// client never sends one: it only retries its most recent request.
var ErrStaleRequest = errors.New("kv: request is older than the client's latest request")

// Result is the outcome of applying a Command.
type Result struct {
	// Found reports whether the key existed before the command ran.
	Found bool
	// Value is the value read by a GET. It is nil for other operations and
	// for missing keys. The caller owns it and may modify it.
	Value []byte
	// Duplicate reports that this exact request (same ClientID and Seq) had
	// already been applied. Found and Value then come from that first run;
	// nothing was changed this time.
	Duplicate bool
}

// Store is an in-memory key-value map that changes only through Apply.
// Applying the same commands in the same order always produces the same
// state, which is what lets every Raft node build the same copy, and lets a
// restarted node rebuild it by re-applying its log.
//
// The state includes a session table: for each client ID, the last sequence
// number applied and its result. Because the table is updated only by Apply,
// it too is rebuilt exactly by replaying the log.
//
// A Store is safe for concurrent use. GETs without a client ID run in
// parallel with each other.
type Store struct {
	mu       sync.RWMutex
	data     map[string][]byte // values are never modified in place, only replaced
	sessions map[uint64]session
}

// session is what the store remembers about one client.
type session struct {
	seq    uint64 // the last sequence number applied
	result Result // its result, returned again for a duplicate
	err    error  // or its error
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{data: make(map[string][]byte), sessions: make(map[uint64]session)}
}

// Apply runs cmd against the map and returns its result.
//
// It returns an error wrapping ErrInvalidCommand, and changes nothing, if
// cmd fails Validate or an APPEND would make the value larger than
// MaxValueSize. With a client ID, a repeat of the client's latest request
// returns the first result with Duplicate set (or the first error), and an
// older request returns ErrStaleRequest; neither changes the map.
//
// PUT and APPEND copy cmd.Value, so the caller may reuse its buffer.
func (s *Store) Apply(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	if cmd.ClientID == 0 {
		if cmd.Op == OpGet {
			return s.get(cmd.Key), nil
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.execute(cmd)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok := s.sessions[cmd.ClientID]; ok {
		switch {
		case cmd.Seq == sess.seq:
			r := sess.result
			r.Value = bytes.Clone(r.Value)
			r.Duplicate = true
			return r, sess.err
		case cmd.Seq < sess.seq:
			return Result{}, fmt.Errorf("%w: client %d sent request %d after request %d",
				ErrStaleRequest, cmd.ClientID, cmd.Seq, sess.seq)
		}
	}
	res, err := s.execute(cmd)
	saved := res
	saved.Value = bytes.Clone(res.Value)
	s.sessions[cmd.ClientID] = session{seq: cmd.Seq, result: saved, err: err}
	return res, err
}

// get reads a key under the read lock.
func (s *Store) get(key string) Result {
	s.mu.RLock()
	v, ok := s.data[key]
	s.mu.RUnlock()
	// Stored values are immutable, so copying outside the lock is safe.
	return Result{Found: ok, Value: bytes.Clone(v)}
}

// execute applies a validated command. The caller holds the write lock.
func (s *Store) execute(cmd Command) (Result, error) {
	old, found := s.data[cmd.Key]
	switch cmd.Op {
	case OpGet:
		return Result{Found: found, Value: bytes.Clone(old)}, nil
	case OpPut:
		s.data[cmd.Key] = bytes.Clone(nonNil(cmd.Value))
	case OpAppend:
		if n := len(old) + len(cmd.Value); n > MaxValueSize {
			return Result{Found: found}, fmt.Errorf("%w: appending would make %q %d bytes (limit %d)",
				ErrInvalidCommand, cmd.Key, n, MaxValueSize)
		}
		// Build a new slice: stored values are never changed in place.
		v := make([]byte, 0, len(old)+len(cmd.Value))
		s.data[cmd.Key] = append(append(v, old...), cmd.Value...)
	case OpDelete:
		delete(s.data, cmd.Key)
	default:
		// Unreachable: Validate rejects unknown ops.
		return Result{}, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, uint8(cmd.Op))
	}
	return Result{Found: found}, nil
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// Len returns the number of keys in the map.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Keys returns every key in the map, sorted.
func (s *Store) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Sorted(maps.Keys(s.data))
}

// Sessions returns the number of clients in the session table.
func (s *Store) Sessions() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.sessions)
}

// Hash returns a fingerprint of the whole state: every key and value, and
// the session table. Two stores that applied the same commands in the same
// order have the same hash, so comparing hashes is a quick way to check that
// replicas agree.
func (s *Store) Hash() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := fnv.New64a()
	if len(s.data) == 0 && len(s.sessions) == 0 {
		return h.Sum64() // a data group has many empty stores, and hashes them often
	}
	var num [binary.MaxVarintLen64]byte
	writeNum := func(v uint64) { h.Write(binary.AppendUvarint(num[:0], v)) }
	writeBytes := func(b []byte) { writeNum(uint64(len(b))); h.Write(b) }

	for _, k := range slices.Sorted(maps.Keys(s.data)) {
		writeBytes([]byte(k))
		writeBytes(s.data[k])
	}
	for _, id := range slices.Sorted(maps.Keys(s.sessions)) {
		sess := s.sessions[id]
		writeNum(id)
		writeNum(sess.seq)
		if sess.result.Found {
			writeNum(1)
		} else {
			writeNum(0)
		}
		writeBytes(sess.result.Value)
		if sess.err != nil {
			writeBytes([]byte(sess.err.Error()))
		} else {
			writeNum(0)
		}
	}
	return h.Sum64()
}
