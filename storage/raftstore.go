package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/gopal089/quorum/raft"
)

// Record types inside a Raft WAL. Each WAL record starts with one of these.
const (
	recEntry     byte = 'E' // index, term (uvarints), then the entry data
	recHardState byte = 'H' // term, vote, commit (uvarints)
	// recSnapshot is the first record of a WAL rewritten after a snapshot:
	// index, term (uvarints) of the snapshot's last entry. The entries in
	// the WAL start right after it.
	recSnapshot byte = 'S'
)

// ErrCorruptRaftLog is returned (wrapped) when a Raft WAL contains records
// that pass their checksums but do not describe a valid Raft state, such as
// a gap in the log. That points to a bug or to a file written by something
// else, so the node must not start from it.
var ErrCorruptRaftLog = errors.New("storage: raft log is inconsistent")

// RaftStorage saves a Raft node's latest snapshot, HardState and log entries,
// so a node that crashes and restarts comes back with exactly what it had
// saved.
//
// The log lives in a WAL. The WAL is append-only, but a Raft follower
// sometimes has to delete entries that conflict with the leader's log
// (AppendEntries receiver rule 3). Raft then hands out the replacement
// entries starting at the first conflicting index. Save just appends them,
// and replay treats an entry record for index i as "the log is now the
// entries before i plus this one": everything from i on is dropped first.
// So the log rebuilt by OpenRaftStorage is always the log as of the last
// Save.
//
// Within one Save, entries are written before the HardState, all in a
// single fsync. If a crash cuts a Save short, recovery keeps a prefix of it:
// at worst some new entries without the new HardState, never a commit index
// that points past the saved entries.
//
// The snapshot lives next to the WAL, in a file of its own (the WAL's name
// with ".snap" instead of ".wal"). SaveSnapshot writes it atomically, then
// rewrites the WAL without the entries the snapshot covers, so the WAL
// stays small. A crash between the two leaves the new snapshot and the old
// WAL; opening then simply skips the entries the snapshot covers.
//
// A RaftStorage is not safe for concurrent use.
type RaftStorage struct {
	walPath, snapPath string

	wal      *WAL
	recovery Recovery // what opening cut off the WAL
	snap     raft.Snapshot
	hs       raft.HardState
	// base and baseTerm are the index and term just before entries: the
	// snapshot's last entry, or 0 and 0 with no snapshot.
	base, baseTerm uint64
	entries        []raft.Entry // the saved log after base
}

// OpenRaftStorage opens (or creates) the Raft WAL at path, and the snapshot
// file next to it, and rebuilds the saved snapshot, HardState and log. A
// damaged tail of the WAL from a crash is cut off, as in WAL.ReadAll;
// Recovery reports it. A damaged snapshot file is an error.
func OpenRaftStorage(path string) (*RaftStorage, error) {
	s := &RaftStorage{walPath: path, snapPath: strings.TrimSuffix(path, ".wal") + ".snap"}
	for _, leftover := range []string{s.walPath + ".tmp", s.snapPath + ".tmp"} {
		if err := removeLeftover(leftover); err != nil {
			return nil, err
		}
	}
	snap, err := readSnapshotFile(s.snapPath)
	if err != nil {
		return nil, err
	}
	w, err := Open(path)
	if err != nil {
		return nil, err
	}
	records, err := w.ReadAll()
	if err != nil {
		w.Close()
		return nil, err
	}
	s.wal, s.recovery = w, w.Recovery()
	for i, rec := range records {
		if err := s.replay(rec); err != nil {
			w.Close()
			return nil, fmt.Errorf("%w: %s, record %d: %w", ErrCorruptRaftLog, path, i, err)
		}
	}
	if err := s.applySnapshot(snap); err != nil {
		w.Close()
		return nil, fmt.Errorf("%w: %s: %w", ErrCorruptRaftLog, path, err)
	}
	if s.hs.Commit > s.lastIndex() {
		w.Close()
		return nil, fmt.Errorf("%w: %s: commit index %d is past the last saved entry %d",
			ErrCorruptRaftLog, path, s.hs.Commit, s.lastIndex())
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
		if e.Index <= s.base || e.Index > s.lastIndex()+1 {
			return fmt.Errorf("entry %d does not follow the log, which ends at %d (after a snapshot at %d)",
				e.Index, s.lastIndex(), s.base)
		}
		// An entry at index i replaces whatever was at i and after.
		s.entries = append(s.entries[:e.Index-s.base-1], e)
	case recHardState:
		hs, err := decodeHardState(rec[1:])
		if err != nil {
			return err
		}
		s.hs = hs
	case recSnapshot:
		index, term, err := decodeIndexTerm(rec[1:])
		if err != nil {
			return err
		}
		s.base, s.baseTerm, s.entries = index, term, nil
	default:
		return fmt.Errorf("unknown record type %q", rec[0])
	}
	return nil
}

// applySnapshot fits the snapshot loaded from its file onto the log loaded
// from the WAL. Normally the WAL starts right after it. After a crash
// between writing a new snapshot and rewriting the WAL, the WAL still holds
// entries the snapshot covers; they are dropped, along with everything
// after them if the WAL's entry at the snapshot's index has another term
// (Figure 13, rules 6 and 7, as when the snapshot was first installed).
func (s *RaftStorage) applySnapshot(snap raft.Snapshot) error {
	switch {
	case snap.IsEmpty() && s.base != 0:
		return fmt.Errorf("the log starts after entry %d, but there is no snapshot file", s.base)
	case snap.IsEmpty():
		return nil
	case snap.Index < s.base:
		return fmt.Errorf("the log starts after entry %d, but the snapshot ends at %d", s.base, snap.Index)
	}
	s.entries = s.entriesAfter(snap)
	s.base, s.baseTerm = snap.Index, snap.Term
	s.snap = snap
	return nil
}

// entriesAfter returns the saved entries that follow snap: the ones after
// its index if the saved log has its last entry, none otherwise.
func (s *RaftStorage) entriesAfter(snap raft.Snapshot) []raft.Entry {
	if snap.Index > s.lastIndex() || s.term(snap.Index) != snap.Term {
		return nil
	}
	return slices.Clone(s.entries[snap.Index-s.base:])
}

// term returns the term of saved entry i, which must be in [base, last].
func (s *RaftStorage) term(i uint64) uint64 {
	if i == s.base {
		return s.baseTerm
	}
	return s.entries[i-s.base-1].Term
}

func (s *RaftStorage) lastIndex() uint64 { return s.base + uint64(len(s.entries)) }

// Snapshot returns the snapshot loaded when the storage was opened, or the
// last one saved since; empty if none.
func (s *RaftStorage) Snapshot() raft.Snapshot { return s.snap }

// InitialState returns the HardState and log loaded when the storage was
// opened (the entries after Snapshot), ready to pass to raft.Config. The
// caller may keep the slice; the storage keeps its own.
func (s *RaftStorage) InitialState() (raft.HardState, []raft.Entry) {
	return s.hs, slices.Clone(s.entries)
}

// LastIndex returns the index of the last saved entry (or of the snapshot,
// if no entry follows it).
func (s *RaftStorage) LastIndex() uint64 { return s.lastIndex() }

// WALSize returns the size of the WAL file in bytes.
func (s *RaftStorage) WALSize() int64 { return s.wal.Size() }

// Recovery reports what was cut off the end of the WAL when it was opened.
func (s *RaftStorage) Recovery() Recovery { return s.recovery }

// Save makes hs (unless empty) and entries durable: written and fsynced
// before Save returns. Entries must be contiguous and start at most one past
// the last saved entry, after the snapshot; an earlier start replaces the
// saved entries from there on. Save with an empty HardState and no entries
// does nothing.
func (s *RaftStorage) Save(hs raft.HardState, entries []raft.Entry) error {
	if hs.IsEmpty() && len(entries) == 0 {
		return nil
	}
	if len(entries) > 0 {
		if first := entries[0].Index; first <= s.base || first > s.lastIndex()+1 {
			return fmt.Errorf("storage: cannot save entry %d: the log ends at %d, after a snapshot at %d",
				first, s.lastIndex(), s.base)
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
		s.entries = append(s.entries[:entries[0].Index-s.base-1], entries...)
	}
	if !hs.IsEmpty() {
		s.hs = hs
	}
	return nil
}

// SaveSnapshot makes snap durable and drops the log entries it covers, in
// two steps that each survive a crash:
//
//  1. The snapshot file is replaced atomically (temp file, fsync, rename).
//  2. The WAL is rewritten, also atomically, with a snapshot marker, the
//     current HardState and only the entries after the snapshot.
//
// The entries after the snapshot are kept only if the saved log has the
// snapshot's last entry; otherwise (a snapshot from the leader that
// replaces a conflicting log) none are kept. A snapshot no newer than the
// saved one is ignored.
func (s *RaftStorage) SaveSnapshot(snap raft.Snapshot) error {
	if snap.IsEmpty() || snap.Index <= s.base {
		return nil
	}
	if err := writeFileAtomic(s.snapPath, encodeSnapshotFile(snap)); err != nil {
		return err
	}
	kept := s.entriesAfter(snap)
	records := [][]byte{encodeIndexTerm(recSnapshot, snap.Index, snap.Term)}
	if !s.hs.IsEmpty() {
		records = append(records, encodeHardState(s.hs))
	}
	for _, e := range kept {
		records = append(records, encodeEntry(e))
	}
	if err := s.rewriteWAL(records); err != nil {
		return err
	}
	s.snap = raft.Snapshot{Index: snap.Index, Term: snap.Term} // the data is in the file
	s.base, s.baseTerm, s.entries = snap.Index, snap.Term, kept
	return nil
}

// rewriteWAL atomically replaces the WAL file with one holding exactly
// records, and switches to it. The new file is locked before the old one
// is released, so the data directory is never left unlocked.
func (s *RaftStorage) rewriteWAL(records [][]byte) error {
	data, err := encodeRecords(records)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.walPath, data); err != nil {
		return err
	}
	w, err := Open(s.walPath)
	if err != nil {
		return err
	}
	if _, err := w.ReadAll(); err != nil {
		w.Close()
		return err
	}
	old := s.wal
	s.wal = w
	if err := old.Close(); err != nil {
		return fmt.Errorf("storage: close the old WAL: %w", err)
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

func encodeIndexTerm(typ byte, index, term uint64) []byte {
	buf := make([]byte, 0, 1+2*binary.MaxVarintLen64)
	buf = append(buf, typ)
	buf = binary.AppendUvarint(buf, index)
	return binary.AppendUvarint(buf, term)
}

func decodeIndexTerm(b []byte) (index, term uint64, err error) {
	index, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, 0, errors.New("bad snapshot marker index")
	}
	term, m := binary.Uvarint(b[n:])
	if m <= 0 || n+m != len(b) || index == 0 {
		return 0, 0, errors.New("bad snapshot marker")
	}
	return index, term, nil
}
