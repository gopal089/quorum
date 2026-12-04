package storage

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gopal089/quorum/raft"
)

// Record types inside a Raft WAL. Each WAL record starts with one of these.
const (
	recEntry     byte = 'E' // index, term (uvarints), then the entry data
	recHardState byte = 'H' // term, vote, commit (uvarints)
)

// ErrCorruptRaftLog is returned (wrapped) when a Raft WAL contains records
// that pass their checksums but do not describe a valid Raft state, such as
// a gap in the log. That points to a bug or to a file written by something
// else, so the node must not start from it.
var ErrCorruptRaftLog = errors.New("storage: raft log is inconsistent")

// RaftStorage saves a Raft node's HardState and log entries in a WAL, so a
// node that crashes and restarts comes back with exactly what it had saved.
//
// The WAL is append-only, but a Raft follower sometimes has to delete
// entries that conflict with the leader's log (AppendEntries receiver rule
// 3). Raft then hands out the replacement entries starting at the first
// conflicting index. Save just appends them, and replay treats an entry
// record for index i as "the log is now entries 1..i-1 plus this one":
// everything from i on is dropped first. So the log rebuilt by
// OpenRaftStorage is always the log as of the last Save.
//
// Within one Save, entries are written before the HardState, all in a
// single fsync. If a crash cuts a Save short, recovery keeps a prefix of it:
// at worst some new entries without the new HardState, never a commit index
// that points past the saved entries.
//
// A RaftStorage is not safe for concurrent use.
type RaftStorage struct {
	wal       *WAL
	hs        raft.HardState
	entries   []raft.Entry // loaded by OpenRaftStorage, handed out by InitialState
	lastIndex uint64       // index of the last saved entry
}

// OpenRaftStorage opens (or creates) the Raft WAL at path and rebuilds the
// saved HardState and log. A damaged tail from a crash is cut off, as in
// WAL.ReadAll; Recovery reports it.
func OpenRaftStorage(path string) (*RaftStorage, error) {
	w, err := Open(path)
	if err != nil {
		return nil, err
	}
	records, err := w.ReadAll()
	if err != nil {
		w.Close()
		return nil, err
	}
	s := &RaftStorage{wal: w}
	for i, rec := range records {
		if err := s.replay(rec); err != nil {
			w.Close()
			return nil, fmt.Errorf("%w: %s, record %d: %w", ErrCorruptRaftLog, path, i, err)
		}
	}
	s.lastIndex = uint64(len(s.entries))
	if s.hs.Commit > s.lastIndex {
		w.Close()
		return nil, fmt.Errorf("%w: %s: commit index %d is past the last saved entry %d",
			ErrCorruptRaftLog, path, s.hs.Commit, s.lastIndex)
	}
	return s, nil
}

// replay applies one WAL record to the in-memory state.
func (s *RaftStorage) replay(rec []byte) error {
	if len(rec) == 0 {
		return errors.New("empty record")
	}
	switch rec[0] {
	case recEntry:
		e, err := decodeEntry(rec[1:])
		if err != nil {
			return err
		}
		if e.Index == 0 || e.Index > uint64(len(s.entries))+1 {
			return fmt.Errorf("entry %d does not follow the %d entries before it", e.Index, len(s.entries))
		}
		// An entry at index i replaces whatever was at i and after.
		s.entries = append(s.entries[:e.Index-1], e)
	case recHardState:
		hs, err := decodeHardState(rec[1:])
		if err != nil {
			return err
		}
		s.hs = hs
	default:
		return fmt.Errorf("unknown record type %q", rec[0])
	}
	return nil
}

// InitialState returns the HardState and log loaded when the storage was
// opened, ready to pass to raft.Config. The caller takes ownership of the
// slice; the storage keeps no copy, so call it once.
func (s *RaftStorage) InitialState() (raft.HardState, []raft.Entry) {
	entries := s.entries
	s.entries = nil
	return s.hs, entries
}

// LastIndex returns the index of the last saved entry.
func (s *RaftStorage) LastIndex() uint64 { return s.lastIndex }

// Recovery reports what was cut off the end of the WAL when it was opened.
func (s *RaftStorage) Recovery() Recovery { return s.wal.Recovery() }

// Save makes hs (unless empty) and entries durable: written and fsynced
// before Save returns. Entries must be contiguous and start at most one past
// the last saved entry; an earlier start replaces the saved entries from
// there on. Save with an empty HardState and no entries does nothing.
func (s *RaftStorage) Save(hs raft.HardState, entries []raft.Entry) error {
	if hs.IsEmpty() && len(entries) == 0 {
		return nil
	}
	if len(entries) > 0 {
		if first := entries[0].Index; first == 0 || first > s.lastIndex+1 {
			return fmt.Errorf("storage: cannot save entry %d after entry %d: it would leave a gap", first, s.lastIndex)
		}
		for i := 1; i < len(entries); i++ {
			if entries[i].Index != entries[i-1].Index+1 {
				return fmt.Errorf("storage: entries to save are not contiguous: %d follows %d",
					entries[i].Index, entries[i-1].Index)
			}
		}
	}

	records := make([][]byte, 0, len(entries)+1)
	for _, e := range entries {
		records = append(records, encodeEntry(e))
	}
	if !hs.IsEmpty() {
		records = append(records, encodeHardState(hs))
	}
	if err := s.wal.Append(records...); err != nil {
		return err
	}
	if len(entries) > 0 {
		s.lastIndex = entries[len(entries)-1].Index
	}
	if !hs.IsEmpty() {
		s.hs = hs
	}
	return nil
}

// Close closes the WAL.
func (s *RaftStorage) Close() error { return s.wal.Close() }

func encodeEntry(e raft.Entry) []byte {
	buf := make([]byte, 0, 1+2*binary.MaxVarintLen64+len(e.Data))
	buf = append(buf, recEntry)
	buf = binary.AppendUvarint(buf, e.Index)
	buf = binary.AppendUvarint(buf, e.Term)
	return append(buf, e.Data...)
}

func decodeEntry(b []byte) (raft.Entry, error) {
	index, n := binary.Uvarint(b)
	if n <= 0 {
		return raft.Entry{}, errors.New("bad entry index")
	}
	b = b[n:]
	term, n := binary.Uvarint(b)
	if n <= 0 {
		return raft.Entry{}, errors.New("bad entry term")
	}
	e := raft.Entry{Index: index, Term: term}
	if data := b[n:]; len(data) > 0 {
		e.Data = data // the record is ours alone; no copy needed
	}
	return e, nil
}

func encodeHardState(hs raft.HardState) []byte {
	buf := make([]byte, 0, 1+3*binary.MaxVarintLen64)
	buf = append(buf, recHardState)
	buf = binary.AppendUvarint(buf, hs.Term)
	buf = binary.AppendUvarint(buf, hs.Vote)
	return binary.AppendUvarint(buf, hs.Commit)
}

func decodeHardState(b []byte) (raft.HardState, error) {
	var vals [3]uint64
	for i := range vals {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return raft.HardState{}, errors.New("bad hard state")
		}
		vals[i], b = v, b[n:]
	}
	if len(b) != 0 {
		return raft.HardState{}, fmt.Errorf("hard state record has %d extra bytes", len(b))
	}
	return raft.HardState{Term: vals[0], Vote: vals[1], Commit: vals[2]}, nil
}
