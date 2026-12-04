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
// entries must be contiguous, start at index 1 and never go down in term.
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

// matchTerm reports whether the log has an entry at index i with term t.
// Every log matches at index 0, the empty position before the first entry.
func (l *raftLog) matchTerm(i, t uint64) bool {
	if i == 0 {
		return t == 0
	}
	return i <= l.lastIndex() && l.term(i) == t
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

// maybeAppend applies AppendEntries receiver rules 3 and 4 for entries that
// follow prev (the caller has already checked that prev matches). It keeps
// entries the log already has, cuts the log at the first conflicting entry,
// and appends whatever is new. It returns the index of the last new entry,
// prev + len(entries).
func (l *raftLog) maybeAppend(prev uint64, entries []Entry) uint64 {
	for i, e := range entries {
		if e.Index > l.lastIndex() {
			// Rule 4: "Append any new entries not already in the log."
			l.append(entries[i:]...)
			break
		}
		if l.term(e.Index) != e.Term {
			// Rule 3: "If an existing entry conflicts with a new one (same
			// index but different terms), delete the existing entry and all
			// that follow it." Then rule 4 appends the rest.
			l.truncateFrom(e.Index)
			l.append(entries[i:]...)
			break
		}
		// Already have this exact entry; a duplicate or reordered message.
		// Never delete matching entries: a stale message must not erase
		// newer ones that follow.
	}
	return prev + uint64(len(entries))
}

// truncateFrom deletes the entry at index i and every entry after it.
func (l *raftLog) truncateFrom(i uint64) {
	l.entries = l.entries[:i-1]
	l.stable = min(l.stable, i-1)
}

// firstIndexOfTerm returns the first index of the run of entries with term t
// that ends at index i.
func (l *raftLog) firstIndexOfTerm(i, t uint64) uint64 {
	for i > 1 && l.term(i-1) == t {
		i--
	}
	return i
}

// lastIndexOfTerm returns the highest index whose entry has term t, or 0 if
// the log has no entry from term t.
func (l *raftLog) lastIndexOfTerm(t uint64) uint64 {
	for i := l.lastIndex(); i > 0; i-- {
		switch et := l.term(i); {
		case et == t:
			return i
		case et < t:
			return 0 // terms only go up along the log
		}
	}
	return 0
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

// stableTo records that the caller has saved every entry up to index i,
// which had term t when it was handed out. If the log changed at i since
// then (a conflicting entry replaced it), nothing is marked.
func (l *raftLog) stableTo(i, t uint64) {
	if i > l.stable && l.matchTerm(i, t) {
		l.stable = i
	}
}
