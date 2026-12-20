package raft

import "fmt"

// raftLog is a node's in-memory copy of the replicated log. Entries up to
// offset have been discarded (they are covered by a snapshot): the log
// holds only the entries after it. Entry i lives at entries[i-offset-1].
// The node's latest snapshot may cover more than offset: a node can keep
// some entries its snapshot covers, for followers that are a little behind.
//
// It also remembers how much of the log has been handed to the caller for
// saving, so Ready can return only the new entries.
type raftLog struct {
	// offset and offsetTerm are the index and term of the last discarded
	// entry (Raft section 7), or 0 and 0 if none has been.
	offset     uint64
	offsetTerm uint64
	entries    []Entry
	// stable is the highest index the caller has saved (via Ready and
	// Advance). Entries after it are "unstable": not yet on disk. It is
	// never below offset.
	stable uint64
}

// newRaftLog builds a log from a snapshot and the entries after it, both
// restored from stable storage. The entries must be contiguous, start right
// after the snapshot (at index 1 with no snapshot) and never go down in term.
func newRaftLog(snap Snapshot, saved []Entry) (*raftLog, error) {
	prevTerm := snap.Term
	for i, e := range saved {
		if want := snap.Index + uint64(i) + 1; e.Index != want {
			return nil, fmt.Errorf("raft: restored entry %d has index %d, want %d", i, e.Index, want)
		}
		if e.Term < prevTerm {
			return nil, fmt.Errorf("raft: restored entry %d has term %d, lower than the entry before it (%d)",
				e.Index, e.Term, prevTerm)
		}
		prevTerm = e.Term
	}
	l := &raftLog{offset: snap.Index, offsetTerm: snap.Term, entries: append([]Entry(nil), saved...)}
	l.stable = l.lastIndex()
	return l, nil
}

// lastIndex is the index of the last entry: the snapshot's last index if no
// entries follow it, or 0 for an empty log with no snapshot.
func (l *raftLog) lastIndex() uint64 { return l.offset + uint64(len(l.entries)) }

// lastTerm is the term of the last entry (or of the snapshot), 0 if none.
func (l *raftLog) lastTerm() uint64 { return l.term(l.lastIndex()) }

// compacted reports whether entry i has been discarded into the snapshot,
// so its term is no longer known. The snapshot's own last index is not
// compacted in this sense: its term is kept.
func (l *raftLog) compacted(i uint64) bool { return i < l.offset }

// term returns the term of the entry at index i. Index 0 (before the first
// entry) has term 0, and the snapshot's last index has the snapshot's term.
// Any index past the end, or discarded into the snapshot, also gives 0;
// callers check compacted first where that matters.
func (l *raftLog) term(i uint64) uint64 {
	switch {
	case i == l.offset:
		return l.offsetTerm
	case i < l.offset, i > l.lastIndex():
		return 0
	}
	return l.entries[i-l.offset-1].Term
}

// matchTerm reports whether the log has an entry at index i with term t.
// Every log matches at index 0, the empty position before the first entry,
// and at its snapshot's last index and term.
func (l *raftLog) matchTerm(i, t uint64) bool {
	return i >= l.offset && i <= l.lastIndex() && l.term(i) == t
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
// follow prev (the caller has already checked that prev matches and is not
// compacted). It keeps entries the log already has, cuts the log at the
// first conflicting entry, and appends whatever is new. It returns the index
// of the last new entry, prev + len(entries).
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

// truncateFrom deletes the entry at index i and every entry after it. i is
// after the snapshot: snapshotted entries are committed and never conflict.
func (l *raftLog) truncateFrom(i uint64) {
	l.entries = l.entries[:i-l.offset-1]
	l.stable = min(l.stable, i-1)
}

// firstIndexOfTerm returns the first index of the run of entries with term t
// that ends at index i, not looking past the snapshot.
func (l *raftLog) firstIndexOfTerm(i, t uint64) uint64 {
	for i > l.offset+1 && l.term(i-1) == t {
		i--
	}
	return i
}

// lastIndexOfTerm returns the highest index whose entry has term t, or 0 if
// the log has no entry from term t (as far as it still knows).
func (l *raftLog) lastIndexOfTerm(t uint64) uint64 {
	for i := l.lastIndex(); i > 0 && i >= l.offset; i-- {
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
	return append([]Entry(nil), l.entries[l.stable-l.offset:]...)
}

// slice returns a copy of the entries with indexes in (lo, hi]. lo must not
// be below the snapshot's last index.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	lo = max(lo, l.offset)
	hi = min(hi, l.lastIndex())
	if lo >= hi {
		return nil
	}
	return append([]Entry(nil), l.entries[lo-l.offset:hi-l.offset]...)
}

// stableTo records that the caller has saved every entry up to index i,
// which had term t when it was handed out. If the log changed at i since
// then (a conflicting entry replaced it), nothing is marked.
func (l *raftLog) stableTo(i, t uint64) {
	if i > l.stable && l.matchTerm(i, t) {
		l.stable = i
	}
}

// compact discards the entries up to and including i, which a snapshot now
// covers. i must be in the log, after the current snapshot.
func (l *raftLog) compact(i uint64) {
	t := l.term(i)
	// Copy what remains, so the discarded entries' memory can be freed.
	l.entries = append([]Entry(nil), l.entries[i-l.offset:]...)
	l.offset, l.offsetTerm = i, t
	l.stable = max(l.stable, i)
}

// restore installs a snapshot received from the leader (Figure 13, receiver
// rules 6 and 7): if the log has an entry with the snapshot's last index and
// term, the entries after it are kept; otherwise the whole log is replaced
// by the snapshot.
func (l *raftLog) restore(snap Snapshot) {
	if l.matchTerm(snap.Index, snap.Term) {
		// Rule 6: "If existing log entry has same index and term as
		// snapshot's last included entry, retain log entries following it."
		l.compact(snap.Index)
		return
	}
	// Rule 7: "Discard the entire log."
	l.entries = nil
	l.offset, l.offsetTerm = snap.Index, snap.Term
	l.stable = snap.Index
}
