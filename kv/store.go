package kv

import (
	"bytes"
	"fmt"
	"sync"
)

// Result is the outcome of applying a Command.
type Result struct {
	// Found reports whether the key existed before the command ran.
	Found bool
	// Value is the value read by a GET. It is nil for PUT, DELETE and missing
	// keys. The caller owns it and may modify it.
	Value []byte
}

// Store is an in-memory key-value map that changes only through Apply.
// Applying the same commands in the same order always produces the same
// state, which is what lets a log rebuild it after a restart (and, later,
// lets every Raft node build the same copy).
//
// A Store is safe for concurrent use. GETs run in parallel with each other.
type Store struct {
	mu   sync.RWMutex
	data map[string][]byte // values are never modified in place, only replaced
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{data: make(map[string][]byte)}
}

// Apply runs cmd against the map and returns its result. It returns an error
// wrapping ErrInvalidCommand, and changes nothing, if cmd fails Validate.
//
// PUT stores a copy of cmd.Value, so the caller may reuse its buffer.
func (s *Store) Apply(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	switch cmd.Op {
	case OpGet:
		s.mu.RLock()
		v, ok := s.data[cmd.Key]
		s.mu.RUnlock()
		// Stored values are immutable, so copying outside the lock is safe.
		return Result{Found: ok, Value: bytes.Clone(v)}, nil

	case OpPut:
		v := make([]byte, len(cmd.Value))
		copy(v, cmd.Value)
		s.mu.Lock()
		_, ok := s.data[cmd.Key]
		s.data[cmd.Key] = v
		s.mu.Unlock()
		return Result{Found: ok}, nil

	case OpDelete:
		s.mu.Lock()
		_, ok := s.data[cmd.Key]
		delete(s.data, cmd.Key)
		s.mu.Unlock()
		return Result{Found: ok}, nil

	default:
		// Unreachable: Validate rejects unknown ops.
		return Result{}, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, uint8(cmd.Op))
	}
}

// Len returns the number of keys in the map.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
