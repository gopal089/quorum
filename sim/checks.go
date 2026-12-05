package sim

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"slices"

	"github.com/gopal089/quorum/raft"
)

// disk is what a node has saved, durably, to stable storage.
type disk struct {
	hardState raft.HardState
	entries   []raft.Entry
	hashes    []uint64 // hashes[i]: hash of entries[0..i], for comparing logs quickly
}

type voteKey struct{ node, term uint64 }

type entryKey struct{ index, term uint64 }

type entryRecord struct {
	hash uint64 // hash of the whole log up to and including this entry
	node uint64 // first node seen with it
}

type commitRecord struct {
	index, hash uint64
	leader      uint64
}

type appliedRecord struct {
	term uint64
	data string
	node uint64
}

type rejectKey struct{ leader, term, index uint64 }

// logChange describes what persist did to a node's saved log.
type logChange struct {
	first, last       uint64 // entries saved (0 if none)
	cutFirst, cutLast uint64 // entries deleted because they conflicted (0 if none)
	cutTerms          []uint64
	noop              bool // the saved entries include a no-op
}

// persist writes entries to sn's disk. An entry at index i replaces whatever
// was saved at i and after, which is how a follower's conflicting entries
// get deleted (AppendEntries receiver rule 3).
func (s *Sim) persist(sn *simNode, entries []raft.Entry) logChange {
	var ch logChange
	d := &sn.disk
	for _, e := range entries {
		if e.Index == 0 || int(e.Index) > len(d.entries)+1 {
			// A broken raft could hand out an entry that leaves a hole in
			// the log. Report it instead of crashing the referee.
			s.violation(LogMatching, fmt.Sprintf("n%d was asked to save entry %d, but its log ends at %d: that leaves a gap",
				sn.id, e.Index, len(d.entries)))
			return ch
		}
		if i := int(e.Index); i <= len(d.entries) && ch.cutFirst == 0 && d.entries[i-1].Term != e.Term {
			ch.cutFirst, ch.cutLast = e.Index, uint64(len(d.entries))
			for _, old := range d.entries[i-1:] {
				if !slices.Contains(ch.cutTerms, old.Term) {
					ch.cutTerms = append(ch.cutTerms, old.Term)
				}
			}
			s.stats.Truncated += len(d.entries) - i + 1
		}
		var prev uint64
		if e.Index > 1 {
			prev = d.hashes[e.Index-2]
		}
		h := hashEntry(prev, e)
		d.entries = append(d.entries[:e.Index-1], e)
		d.hashes = append(d.hashes[:e.Index-1], h)
		if ch.first == 0 {
			ch.first = e.Index
		}
		ch.last = e.Index
		ch.noop = ch.noop || e.IsNoop()
		s.checkLogMatching(sn.id, e, h)
	}
	return ch
}

// hashEntry extends the hash of a log by one entry. Two logs have the same
// hash at index i only if they hold the same entries 1..i.
func hashEntry(prev uint64, e raft.Entry) uint64 {
	h := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:], prev)
	binary.LittleEndian.PutUint64(buf[8:], e.Index)
	binary.LittleEndian.PutUint64(buf[16:], e.Term)
	h.Write(buf[:])
	h.Write(e.Data)
	return h.Sum64()
}

// checkLogMatching checks the Log Matching property: an entry with a given
// index and term always sits on the same history.
func (s *Sim) checkLogMatching(node uint64, e raft.Entry, hash uint64) {
	k := entryKey{e.Index, e.Term}
	rec, seen := s.entries[k]
	if !seen {
		s.entries[k] = entryRecord{hash: hash, node: node}
		return
	}
	if rec.hash != hash {
		s.violation(LogMatching, fmt.Sprintf("n%d and n%d both have entry %d from term %d, but their logs up to it differ",
			node, rec.node, e.Index, e.Term))
	}
}

// checkLeaderCompleteness checks that a node that just became leader of
// term has every entry committed in an earlier term.
func (s *Sim) checkLeaderCompleteness(sn *simNode, term uint64) {
	terms := make([]uint64, 0, len(s.committed))
	for t := range s.committed {
		if t < term {
			terms = append(terms, t)
		}
	}
	slices.Sort(terms)
	for _, t := range terms {
		c := s.committed[t]
		if uint64(len(sn.disk.hashes)) < c.index || sn.disk.hashes[c.index-1] != c.hash {
			s.violation(LeaderCompleteness, fmt.Sprintf("n%d became leader of term %d without entry %d, which n%d committed in term %d",
				sn.id, term, c.index, c.leader, t))
			return
		}
	}
}

func (s *Sim) recordRoleChange(sn *simNode, before, after raft.Status, cause *raft.Message) {
	id := sn.id
	// A node votes for itself in a newer term only when it starts an
	// election.
	if after.Term > before.Term && after.Vote == id {
		s.stats.Elections++
		s.record(Event{Kind: EvCampaign, Node: id, Term: after.Term})
	}

	if after.Role == raft.Leader && (before.Role != raft.Leader || before.Term != after.Term) {
		k := voteKey{id, after.Term}
		voters := append([]uint64{id}, s.received[k]...)
		slices.Sort(voters)
		voters = slices.Compact(voters)
		s.record(Event{Kind: EvLeader, Node: id, Term: after.Term, Voters: voters})
		if other, ok := s.leaders[after.Term]; ok && other != id {
			s.violation(ElectionSafety, fmt.Sprintf("two leaders in term %d: n%d and n%d", after.Term, other, id))
		}
		s.leaders[after.Term] = id
		s.checkLeaderCompleteness(sn, after.Term)
	}

	if before.Role != raft.Follower && after.Role == raft.Follower {
		var why string
		switch {
		case after.Term > before.Term && cause != nil:
			why = fmt.Sprintf("n%d is already in term %d (it was in term %d)", cause.From, after.Term, before.Term)
		case after.Term > before.Term:
			why = fmt.Sprintf("it moved to term %d", after.Term)
		default:
			why = fmt.Sprintf("n%d already won term %d", after.Lead, after.Term)
		}
		was := "candidate"
		if before.Role == raft.Leader {
			was = "leader"
		}
		s.record(Event{Kind: EvStepDown, Node: id, Term: after.Term, Detail: fmt.Sprintf("was %s, %s", was, why)})
	}
}

func (s *Sim) recordLogChange(sn *simNode, after raft.Status, ch logChange, cause *raft.Message) {
	if ch.first == 0 {
		return
	}
	leader := after.Lead
	if cause != nil && cause.Type == raft.MsgApp {
		leader = cause.From
	}
	if ch.cutFirst != 0 {
		terms := make([]string, len(ch.cutTerms))
		for i, t := range ch.cutTerms {
			terms[i] = fmt.Sprint(t)
		}
		s.record(Event{Kind: EvTruncate, Node: sn.id, Term: after.Term, Peer: leader,
			First: ch.cutFirst, Last: ch.cutLast, Detail: "from term " + joinAnd(terms)})
	}
	switch {
	case after.Role == raft.Leader && ch.noop:
		s.record(Event{Kind: EvNoop, Node: sn.id, Term: after.Term, First: ch.last, Last: ch.last})
	case after.Role != raft.Leader:
		s.record(Event{Kind: EvStore, Node: sn.id, Term: after.Term, Peer: leader, First: ch.first, Last: ch.last})
	}
}

// recordReject logs why a follower rejected AppendEntries, once per probe.
func (s *Sim) recordReject(resp raft.Message, cause *raft.Message) {
	if cause == nil || cause.Type != raft.MsgApp {
		return
	}
	k := rejectKey{resp.To, resp.Term, resp.Index}
	if s.lastReject[resp.From] == k {
		return // the same probe again, retried by a heartbeat
	}
	s.lastReject[resp.From] = k
	var why string
	if resp.ConflictTerm == 0 {
		why = fmt.Sprintf("its log is too short to have entry %d (term %d), so it asks the leader to start again at entry %d",
			cause.PrevLogIndex, cause.PrevLogTerm, resp.ConflictIndex)
	} else {
		why = fmt.Sprintf("its entry %d is from term %d, not term %d; its term-%d entries start at %d, so the leader can skip back past all of them",
			cause.PrevLogIndex, resp.ConflictTerm, cause.PrevLogTerm, resp.ConflictTerm, resp.ConflictIndex)
	}
	s.record(Event{Kind: EvReject, Node: resp.From, Term: resp.Term, Peer: resp.To,
		First: cause.PrevLogIndex, Last: cause.PrevLogIndex, Detail: why})
}

// recordCommit logs a leader's commit and remembers it for the Leader
// Completeness check.
func (s *Sim) recordCommit(sn *simNode, oldCommit uint64, after raft.Status) {
	idx := after.Commit
	if idx > uint64(len(sn.disk.hashes)) {
		s.violation(StateMachineSafety, fmt.Sprintf("n%d committed entry %d, but has only saved %d entries",
			sn.id, idx, len(sn.disk.hashes)))
		return
	}
	hash := sn.disk.hashes[idx-1]
	if c, ok := s.committed[after.Term]; !ok || idx > c.index {
		s.committed[after.Term] = commitRecord{index: idx, hash: hash, leader: sn.id}
	}

	var holders []uint64
	for _, other := range s.nodes {
		if uint64(len(other.disk.hashes)) >= idx && other.disk.hashes[idx-1] == hash {
			holders = append(holders, other.id)
		}
	}
	var what []string
	for _, e := range sn.disk.entries[oldCommit:idx] {
		what = append(what, describeEntry(e.Data))
	}
	if len(what) > 4 {
		what = append(what[:3], fmt.Sprintf("%d more", len(what)-3))
	}
	one := idx == oldCommit+1
	s.record(Event{Kind: EvCommit, Node: sn.id, Term: after.Term, First: oldCommit + 1, Last: idx,
		Detail: fmt.Sprintf("%s. %s %s, a majority, so %s can never be lost",
			joinAnd(what), nodeList(holders), pick(one, "have it", "have them"), pick(one, "it", "they"))})
}

// recordVote logs a vote decision and checks that no node votes for two
// candidates in one term.
func (s *Sim) recordVote(resp raft.Message, voter raft.Status, cause *raft.Message) {
	voterID, candidate, term := resp.From, resp.To, resp.Term
	if resp.VoteGranted {
		k := voteKey{voterID, term}
		if prev, ok := s.grants[k]; ok && prev != candidate {
			s.violation(ElectionSafety, fmt.Sprintf("n%d voted for both n%d and n%d in term %d", voterID, prev, candidate, term))
		}
		s.grants[k] = candidate
		s.record(Event{Kind: EvVote, Node: voterID, Term: term, Peer: candidate})
		return
	}

	why := "its own log is more up to date"
	switch {
	case cause != nil && cause.Term < term:
		why = fmt.Sprintf("n%d's term %d is out of date", candidate, cause.Term)
		term = cause.Term
	case voter.Vote == voterID:
		why = "it is a candidate itself and voted for itself"
		if voter.Role == raft.Leader {
			why = "it is already the leader of this term"
		}
	case voter.Vote != raft.None && voter.Vote != candidate:
		why = fmt.Sprintf("it already voted for n%d", voter.Vote)
	case cause != nil:
		why = fmt.Sprintf("its log (last entry %d, term %d) is more up to date than n%d's (last entry %d, term %d)",
			voter.LastIndex, voter.LastTerm, candidate, cause.LastLogIndex, cause.LastLogTerm)
	}
	s.record(Event{Kind: EvVoteRefused, Node: voterID, Term: term, Peer: candidate, Detail: why})
}
