package raft

import "fmt"

// raftLog is a node's in-memory copy of the replicated log. Entry i (indexes
// start at 1) lives at entries[i-1].
//
// It also remembers how much of the log has been handed to the caller for
// saving, so Ready can return only the new entries.
type raftLog struct {
	entries []Entry
	// stable is the highest index the caller has saved (via Ready and
	// Advance). Entries after it are "unstable": not yet on disk.
	stable uint64
}

// newRaftLog builds a log from entries restored from stable storage. The
// entries must be contiguous and start at index 1.
func newRaftLog(saved []Entry) (*raftLog, error) {
	for i, e := range saved {
		if want := uint64(i + 1); e.Index != want {
			return nil, fmt.Errorf("raft: restored entry %d has index %d, want %d", i, e.Index, want)
		}
		if i > 0 && e.Term < saved[i-1].Term {
			return nil, fmt.Errorf("raft: restored entry %d has term %d, lower than the entry before it (%d)",
				e.Index, e.Term, saved[i-1].Term)
		}
	}
	l := &raftLog{entries: append([]Entry(nil), saved...)}
	l.stable = l.lastIndex()
	return l, nil
}

// lastIndex is the index of the last entry, or 0 for an empty log.
func (l *raftLog) lastIndex() uint64 { return uint64(len(l.entries)) }

// lastTerm is the term of the last entry, or 0 for an empty log.
func (l *raftLog) lastTerm() uint64 { return l.term(l.lastIndex()) }

// term returns the term of the entry at index i. Index 0 (before the first
// entry) has term 0, as does any index past the end.
func (l *raftLog) term(i uint64) uint64 {
	if i == 0 || i > l.lastIndex() {
		return 0
	}
	return l.entries[i-1].Term
}

// isUpToDate reports whether a log ending at (lastIndex, lastTerm) is at
// least as up to date as this one (Raft section 5.4.1): the log whose last
// entry has the later term wins; if the terms are equal, the longer log wins.
func (l *raftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
	ourTerm := l.lastTerm()
	return lastTerm > ourTerm || (lastTerm == ourTerm && lastIndex >= l.lastIndex())
}

// append adds new entries at the end of the log.
func (l *raftLog) append(es ...Entry) {
	l.entries = append(l.entries, es...)
}

// unstableEntries returns the entries not yet saved by the caller.
func (l *raftLog) unstableEntries() []Entry {
	if l.stable >= l.lastIndex() {
		return nil
	}
	return append([]Entry(nil), l.entries[l.stable:]...)
}

// slice returns a copy of the entries with indexes in (lo, hi].
func (l *raftLog) slice(lo, hi uint64) []Entry {
	hi = min(hi, l.lastIndex())
	if lo >= hi {
		return nil
	}
	return append([]Entry(nil), l.entries[lo:hi]...)
}

// stableTo records that the caller has saved every entry up to index i.
func (l *raftLog) stableTo(i uint64) {
	if i > l.stable {
		l.stable = min(i, l.lastIndex())
	}
}
