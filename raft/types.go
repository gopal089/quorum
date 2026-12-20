package raft

import "fmt"

// None is the zero node ID. It means "no node": no vote cast, no known leader.
// Real node IDs start at 1.
const None uint64 = 0

// Role is the part a node currently plays in the cluster (Raft section 5.1).
type Role uint8

const (
	// Follower is the default role: it answers requests from leaders and
	// candidates and starts an election if it hears from neither.
	Follower Role = iota
	// Candidate is a node trying to become leader for a new term.
	Candidate
	// Leader handles client requests and sends heartbeats to keep its
	// followers from starting elections.
	Leader
	// PreCandidate is a node asking whether it could win an election
	// before it starts one (PreVote, Ongaro's thesis section 9.6). Its term
	// has not changed yet.
	PreCandidate
)

// String returns "follower", "candidate" or "leader".
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	case PreCandidate:
		return "pre-candidate"
	default:
		return fmt.Sprintf("Role(%d)", uint8(r))
	}
}

// MessageType identifies one of the Raft RPCs or its response.
type MessageType uint8

const (
	// MsgVote is a RequestVote RPC: a candidate asking for a vote.
	MsgVote MessageType = iota + 1
	// MsgVoteResp answers a MsgVote.
	MsgVoteResp
	// MsgApp is an AppendEntries RPC from a leader. With no entries it is a
	// heartbeat.
	MsgApp
	// MsgAppResp answers a MsgApp. It also answers a MsgSnap.
	MsgAppResp
	// MsgSnap is an InstallSnapshot RPC (Raft section 7, Figure 13): the
	// leader sends its latest snapshot to a follower that needs entries the
	// leader has already discarded. The follower answers with a MsgAppResp
	// whose Index is the snapshot's last included index.
	MsgSnap
	// MsgPreVote asks "would you vote for me?" before an election (PreVote,
	// Ongaro's thesis section 9.6). Its Term is the term the sender would
	// campaign in; neither side changes its own term or vote.
	MsgPreVote
	// MsgPreVoteResp answers a MsgPreVote.
	MsgPreVoteResp
)

// String returns the RPC name, such as "RequestVote".
func (t MessageType) String() string {
	switch t {
	case MsgVote:
		return "RequestVote"
	case MsgVoteResp:
		return "RequestVoteResponse"
	case MsgApp:
		return "AppendEntries"
	case MsgAppResp:
		return "AppendEntriesResponse"
	case MsgSnap:
		return "InstallSnapshot"
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResponse"
	default:
		return fmt.Sprintf("MessageType(%d)", uint8(t))
	}
}

// Message is one Raft RPC or response, travelling from one node to another.
// The fields follow Figure 2 of the Raft paper. Each message type uses only
// some of them; the others stay zero.
type Message struct {
	Type MessageType
	From uint64 // sender: candidateId for RequestVote, leaderId for AppendEntries
	To   uint64 // receiver
	Term uint64 // sender's current term (every RPC and response carries it)

	// RequestVote arguments: the candidate's last log entry, used by the
	// voter to check that the candidate's log is at least as up to date.
	LastLogIndex uint64
	LastLogTerm  uint64

	// AppendEntries arguments.
	PrevLogIndex uint64  // index of the entry just before Entries
	PrevLogTerm  uint64  // term of that entry
	Entries      []Entry // empty for a heartbeat
	LeaderCommit uint64  // leader's commit index

	// VoteGranted is the RequestVote result.
	VoteGranted bool
	// Success is the AppendEntries result.
	Success bool

	// AppendEntriesResponse details, beyond Figure 2's term and success.
	// Responses can arrive late, twice or out of order, so each one says
	// which request it answers.
	//
	// Index: on success, the last index the follower's log now matches the
	// leader's (PrevLogIndex + len(Entries)); on failure, the PrevLogIndex
	// that was rejected.
	Index uint64
	// ConflictTerm and ConflictIndex are fast-backup hints sent on failure
	// (Raft section 5.3, last paragraphs). If the follower's log is too
	// short, ConflictTerm is 0 and ConflictIndex is its last index + 1.
	// Otherwise ConflictTerm is the term of its entry at PrevLogIndex and
	// ConflictIndex is the first index it holds from that term.
	ConflictTerm  uint64
	ConflictIndex uint64

	// Snapshot is the InstallSnapshot argument: the leader's latest
	// snapshot. Figure 13 sends it in chunks (offset, data, done); here raft
	// sends it whole and the transport splits it into chunks on the wire.
	Snapshot Snapshot

	// Context numbers a leader's ReadIndex heartbeat rounds. A leader puts
	// its latest round in every AppendEntries and InstallSnapshot, and the
	// follower copies it into its response, so the leader knows which
	// rounds a follower has answered.
	Context uint64
}

// String returns a short human-readable description, for logs and tests.
func (m Message) String() string {
	s := fmt.Sprintf("%s n%d->n%d term=%d", m.Type, m.From, m.To, m.Term)
	switch m.Type {
	case MsgVote, MsgPreVote:
		s += fmt.Sprintf(" lastLog=%d@%d", m.LastLogIndex, m.LastLogTerm)
	case MsgVoteResp, MsgPreVoteResp:
		s += fmt.Sprintf(" granted=%v", m.VoteGranted)
	case MsgApp:
		s += fmt.Sprintf(" prev=%d@%d entries=%d commit=%d",
			m.PrevLogIndex, m.PrevLogTerm, len(m.Entries), m.LeaderCommit)
	case MsgAppResp:
		s += fmt.Sprintf(" success=%v index=%d", m.Success, m.Index)
		if !m.Success {
			s += fmt.Sprintf(" conflict=%d@%d", m.ConflictIndex, m.ConflictTerm)
		}
	case MsgSnap:
		s += fmt.Sprintf(" snapshot=%d@%d bytes=%d", m.Snapshot.Index, m.Snapshot.Term, len(m.Snapshot.Data))
	}
	return s
}

// Entry is one record in the replicated log.
type Entry struct {
	Index uint64 // position in the log, starting at 1
	Term  uint64 // term of the leader that created the entry
	// Data is the client command, opaque to raft. It is empty only for the
	// no-op entry a new leader appends at the start of its term; Propose
	// refuses empty commands, so callers can skip empty entries when
	// applying.
	Data []byte
}

// IsNoop reports whether e is a leader's start-of-term no-op entry.
func (e Entry) IsNoop() bool { return len(e.Data) == 0 }

// Snapshot replaces a prefix of the log (Raft section 7): Data is the state
// machine's state after applying every entry up to Index, whose term is
// Term. Once a node has a snapshot it can discard those entries.
type Snapshot struct {
	Index uint64 // last included index
	Term  uint64 // last included term
	Data  []byte // the state machine's state, opaque to raft
}

// IsEmpty reports whether s is the zero Snapshot (no snapshot).
func (s Snapshot) IsEmpty() bool { return s.Index == 0 }

// HardState is the state a node must save to stable storage before it sends
// any message (Figure 2, "Persistent state on all servers"). Commit is not in
// Figure 2's list; saving it lets a restarted node re-apply committed entries
// without waiting to hear from a leader.
type HardState struct {
	Term   uint64 // latest term this node has seen
	Vote   uint64 // candidate voted for in Term, or None
	Commit uint64 // highest log index known to be committed
}

// IsEmpty reports whether hs is the zero HardState. In a Ready, an empty
// HardState means "unchanged, nothing to save".
func (hs HardState) IsEmpty() bool { return hs == HardState{} }

// Ready is a batch of work the caller must do, in this order:
//
//  1. Save Snapshot (if not empty), then HardState (if not empty) and
//     Entries, to stable storage, and fsync.
//  2. Send Messages.
//  3. If Snapshot is not empty, replace the state machine's state with
//     Snapshot.Data. Then apply CommittedEntries to the state machine.
//  4. Call Node.Advance.
//
// Step 1 must finish before step 2: a node must never tell another node
// about a vote, an entry or a snapshot that it could forget in a crash.
type Ready struct {
	// Snapshot is a snapshot received from the leader (InstallSnapshot),
	// empty if none. The log entries it covers are gone from the node's log.
	Snapshot         Snapshot
	HardState        HardState // empty if unchanged since the last Ready
	Entries          []Entry   // new log entries to save
	Messages         []Message // messages to send
	CommittedEntries []Entry   // entries that are committed and not yet applied
	// ReadStates are ReadIndex requests that are ready: answer each one
	// from the state machine once it has applied entry Index.
	ReadStates []ReadState
}

// ReadState is a ReadIndex request whose read point is known: the request
// may be answered from the state machine once every entry up to Index has
// been applied (Raft section 8; Ongaro's thesis, section 6.4).
type ReadState struct {
	ID    uint64 // the caller's ID for the request, from Node.ReadIndex
	Index uint64 // the commit index when the request arrived
}

// containsUpdates reports whether rd holds any work.
func (rd Ready) containsUpdates() bool {
	return !rd.Snapshot.IsEmpty() || !rd.HardState.IsEmpty() || len(rd.Entries) > 0 ||
		len(rd.Messages) > 0 || len(rd.CommittedEntries) > 0 || len(rd.ReadStates) > 0
}

// Status is a snapshot of a node's volatile and persistent state, for tests,
// the simulator and debugging.
type Status struct {
	ID        uint64
	Role      Role
	Term      uint64
	Vote      uint64
	Lead      uint64 // leader this node currently follows, or None
	Commit    uint64 // commitIndex: highest entry known to be committed
	Applied   uint64 // lastApplied: highest entry handed out for applying
	LastIndex uint64
	LastTerm  uint64
	// SnapshotIndex and SnapshotTerm describe the node's latest snapshot.
	SnapshotIndex uint64
	SnapshotTerm  uint64
	// FirstIndex is the first entry still in the in-memory log: entries
	// before it have been discarded. It is at most SnapshotIndex+1 (see
	// Config.KeepEntries).
	FirstIndex uint64
}
