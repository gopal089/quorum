package raft

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
)

// Rand is the source of randomness for election timeouts. *rand.Rand from
// math/rand/v2 satisfies it. Passing it in (instead of using a global random
// source) keeps raft deterministic: the same seed gives the same timeouts.
type Rand interface {
	// IntN returns a number in [0, n).
	IntN(n int) int
}

// Config describes one node. To restart a node after a crash, pass the
// HardState and Entries it saved before the crash.
type Config struct {
	// ID is this node's ID. It must be non-zero and listed in Peers.
	ID uint64
	// Peers lists the IDs of every voting member, including ID.
	Peers []uint64
	// ElectionTick is the base election timeout, in ticks. Each node waits a
	// random number of ticks in [ElectionTick, 2*ElectionTick) before
	// starting an election (Raft section 5.2). Must be greater than
	// HeartbeatTick.
	ElectionTick int
	// HeartbeatTick is how many ticks a leader waits between heartbeats.
	HeartbeatTick int
	// Rand supplies randomness for election timeouts.
	Rand Rand

	// HardState is the persistent state saved before a restart. Zero for a
	// brand-new node.
	HardState HardState
	// Entries is the log saved before a restart, starting at index 1.
	Entries []Entry
	// Applied is the highest log index the state machine has already
	// applied. Zero means "apply every committed entry again".
	Applied uint64
}

// ErrNotLeader is returned by Propose on a node that is not the leader.
var ErrNotLeader = errors.New("raft: not the leader")

// Node is one Raft participant. It is a pure state machine: it never touches
// the network, the disk or the clock, and it starts no goroutines. The caller
// drives it:
//
//   - Tick advances logical time by one tick.
//   - Step delivers a message from another node.
//   - Propose asks the leader to add a client command to the log.
//   - Ready returns the work the caller must do (save, send, apply), and
//     Advance reports that the work is done.
//
// A Node is not safe for concurrent use; the caller serializes calls.
type Node struct {
	id            uint64
	peers         []uint64 // sorted, includes id
	electionTick  int
	heartbeatTick int
	rand          Rand

	role    Role
	term    uint64 // currentTerm (persistent)
	vote    uint64 // votedFor in term, or None (persistent)
	lead    uint64 // leader of the current term, if known
	commit  uint64 // commitIndex
	applied uint64 // lastApplied
	log     *raftLog

	electionElapsed           int // ticks since the timer was last reset (followers, candidates)
	heartbeatElapsed          int // ticks since the last heartbeat (leader)
	randomizedElectionTimeout int // current timeout, in [electionTick, 2*electionTick)

	// votes holds the RequestVote responses a candidate has received in the
	// current term: true for granted, false for refused.
	votes map[uint64]bool

	msgs          []Message // outbox, emptied by Advance
	prevHardState HardState // the HardState the caller last saved
	pending       *readyMark
}

// readyMark remembers what the last Ready handed out, so Advance can mark
// exactly that work as done.
type readyMark struct {
	hardState HardState
	lastEntry uint64 // index of the last entry in Ready.Entries
	msgs      int    // number of messages in Ready.Messages
	applied   uint64 // index of the last entry in Ready.CommittedEntries
}

// NewNode creates a node from cfg. A new node starts as a follower in term
// HardState.Term.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	log, err := newRaftLog(cfg.Entries)
	if err != nil {
		return nil, err
	}
	hs := cfg.HardState
	if hs.Commit > log.lastIndex() {
		return nil, fmt.Errorf("raft: HardState.Commit %d is past the last log index %d", hs.Commit, log.lastIndex())
	}
	if hs.Term < log.lastTerm() {
		return nil, fmt.Errorf("raft: HardState.Term %d is lower than the last entry's term %d", hs.Term, log.lastTerm())
	}
	if cfg.Applied > hs.Commit {
		return nil, fmt.Errorf("raft: Applied %d is past HardState.Commit %d", cfg.Applied, hs.Commit)
	}

	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	n := &Node{
		id:            cfg.ID,
		peers:         peers,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		rand:          cfg.Rand,
		role:          Follower,
		term:          hs.Term,
		vote:          hs.Vote,
		commit:        hs.Commit,
		applied:       cfg.Applied,
		log:           log,
		prevHardState: hs, // already on disk
	}
	n.resetElectionTimer()
	return n, nil
}

func (c Config) validate() error {
	if c.ID == None {
		return errors.New("raft: Config.ID must not be zero")
	}
	seen := make(map[uint64]bool, len(c.Peers))
	for _, p := range c.Peers {
		if p == None {
			return errors.New("raft: Config.Peers must not contain zero")
		}
		if seen[p] {
			return fmt.Errorf("raft: Config.Peers lists n%d twice", p)
		}
		seen[p] = true
	}
	if !seen[c.ID] {
		return fmt.Errorf("raft: Config.Peers must include this node (n%d)", c.ID)
	}
	if c.HeartbeatTick < 1 {
		return errors.New("raft: Config.HeartbeatTick must be at least 1")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return fmt.Errorf("raft: Config.ElectionTick (%d) must be greater than HeartbeatTick (%d)",
			c.ElectionTick, c.HeartbeatTick)
	}
	if c.Rand == nil {
		return errors.New("raft: Config.Rand is required")
	}
	if v := c.HardState.Vote; v != None && !seen[v] {
		return fmt.Errorf("raft: HardState.Vote n%d is not in Config.Peers", v)
	}
	return nil
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastHeartbeat()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.randomizedElectionTimeout {
		// Figure 2, Followers: "If election timeout elapses without receiving
		// AppendEntries RPC from current leader or granting vote to
		// candidate: convert to candidate."
		// Figure 2, Candidates: "If election timeout elapses: start new
		// election."
		n.campaign()
	}
}

// Step processes a message from another node. It returns an error only for
// messages that cannot belong to this cluster (wrong recipient, unknown
// sender or unknown type); such messages are ignored.
func (n *Node) Step(m Message) error {
	if m.To != n.id {
		return fmt.Errorf("raft: n%d received a message addressed to n%d", n.id, m.To)
	}
	if m.From == n.id || !slices.Contains(n.peers, m.From) {
		return fmt.Errorf("raft: n%d received a message from unknown node n%d", n.id, m.From)
	}
	switch m.Type {
	case MsgVote, MsgVoteResp, MsgApp, MsgAppResp:
	default:
		return fmt.Errorf("raft: n%d received a message of unknown type %d", n.id, m.Type)
	}

	switch {
	case m.Term > n.term:
		// Figure 2, All Servers: "If RPC request or response contains term
		// T > currentTerm: set currentTerm = T, convert to follower."
		lead := None
		if m.Type == MsgApp {
			lead = m.From // only a leader sends AppendEntries
		}
		n.becomeFollower(m.Term, lead)

	case m.Term < n.term:
		// Figure 2, RequestVote and AppendEntries receiver rule 1: "Reply
		// false if term < currentTerm." The reply carries our term, so a
		// stale candidate or leader learns it is out of date and steps down.
		// Stale responses answer requests from an older term; drop them.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, VoteGranted: false})
		case MsgApp:
			n.send(Message{Type: MsgAppResp, To: m.From, Success: false})
		}
		return nil
	}

	// From here on, m.Term == n.term.
	switch m.Type {
	case MsgVote:
		n.handleRequestVote(m)
	case MsgVoteResp:
		n.handleVoteResponse(m)
	case MsgApp:
		n.handleAppendEntries(m)
	case MsgAppResp:
		n.handleAppendResponse(m)
	}
	return nil
}

// Propose appends data to the leader's log as a new entry. It returns
// ErrNotLeader on any other node; the caller should retry with the leader.
//
// The new entry appears in the next Ready's Entries so the caller can save
// it. Replicating entries to followers and committing them is the job of
// AppendEntries log replication (Raft section 5.3), which builds on this.
func (n *Node) Propose(data []byte) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	n.log.append(Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: bytes.Clone(data)})
	return nil
}

// HasReady reports whether Ready would return any work.
func (n *Node) HasReady() bool {
	return n.hardState() != n.prevHardState ||
		n.log.stable < n.log.lastIndex() ||
		len(n.msgs) > 0 ||
		n.commit > n.applied
}

// Ready returns the work the caller must do now. See the Ready type for the
// required order. Calling Ready again before Advance returns the same work
// plus anything new; Advance then marks all of it as done.
func (n *Node) Ready() Ready {
	rd := Ready{
		Entries:          n.log.unstableEntries(),
		Messages:         slices.Clone(n.msgs),
		CommittedEntries: n.log.slice(n.applied, n.commit),
	}
	if hs := n.hardState(); hs != n.prevHardState {
		rd.HardState = hs
	}
	mark := &readyMark{hardState: rd.HardState, msgs: len(rd.Messages), applied: n.applied}
	if len(rd.Entries) > 0 {
		mark.lastEntry = rd.Entries[len(rd.Entries)-1].Index
	}
	if len(rd.CommittedEntries) > 0 {
		mark.applied = rd.CommittedEntries[len(rd.CommittedEntries)-1].Index
	}
	n.pending = mark
	return rd
}

// Advance tells the node that the caller has finished the work in the last
// Ready: saved the HardState and entries, sent the messages and applied the
// committed entries.
func (n *Node) Advance() {
	p := n.pending
	if p == nil {
		return
	}
	n.pending = nil
	if !p.hardState.IsEmpty() {
		n.prevHardState = p.hardState
	}
	n.log.stableTo(p.lastEntry)
	n.msgs = slices.Clone(n.msgs[p.msgs:])
	n.applied = max(n.applied, p.applied)
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	return Status{
		ID:        n.id,
		Role:      n.role,
		Term:      n.term,
		Vote:      n.vote,
		Lead:      n.lead,
		Commit:    n.commit,
		LastIndex: n.log.lastIndex(),
		LastTerm:  n.log.lastTerm(),
	}
}

// ---- elections (Raft section 5.2) ----

// campaign turns this node into a candidate and asks every peer for a vote.
func (n *Node) campaign() {
	n.becomeCandidate()
	if n.wonElection() { // a one-node cluster votes for itself and wins
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{
			Type:         MsgVote,
			To:           p,
			LastLogIndex: n.log.lastIndex(),
			LastLogTerm:  n.log.lastTerm(),
		})
	}
}

// handleRequestVote answers a RequestVote for the current term.
func (n *Node) handleRequestVote(m Message) {
	// Figure 2, RequestVote receiver rule 2: "If votedFor is null or
	// candidateId, and candidate's log is at least as up-to-date as
	// receiver's log, grant vote." A candidate or leader has voted for
	// itself in this term, so it always refuses.
	canVote := n.vote == None || n.vote == m.From
	grant := canVote && n.log.isUpToDate(m.LastLogIndex, m.LastLogTerm)
	if grant {
		n.vote = m.From
		// Figure 2, Followers: granting a vote counts as hearing from a
		// would-be leader, so the election timer starts over.
		n.resetElectionTimer()
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, VoteGranted: grant})
}

// handleVoteResponse counts a vote for this term's candidacy.
func (n *Node) handleVoteResponse(m Message) {
	if n.role != Candidate {
		return // already won or stepped down; late responses don't matter
	}
	n.votes[m.From] = m.VoteGranted
	// Figure 2, Candidates: "If votes received from majority of servers:
	// become leader."
	if n.wonElection() {
		n.becomeLeader()
	}
}

// wonElection reports whether a majority of the cluster granted this node
// its vote in the current term.
func (n *Node) wonElection() bool {
	granted := 0
	for _, ok := range n.votes {
		if ok {
			granted++
		}
	}
	return granted >= n.quorum()
}

// quorum is the number of nodes that make a majority.
func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

// ---- AppendEntries ----

// broadcastHeartbeat sends an empty AppendEntries to every follower.
func (n *Node) broadcastHeartbeat() {
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		// A heartbeat with no entries. Log replication (section 5.3) fills in
		// PrevLogIndex, PrevLogTerm, Entries and LeaderCommit from each
		// follower's nextIndex.
		n.send(Message{Type: MsgApp, To: p})
	}
}

// handleAppendEntries handles an AppendEntries from the leader of the
// current term.
func (n *Node) handleAppendEntries(m Message) {
	switch n.role {
	case Leader:
		// Another leader in our own term would break Election Safety. It
		// cannot happen while every node follows the voting rules; refuse.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: false})
		return
	case Candidate:
		// Figure 2, Candidates: "If AppendEntries RPC received from new
		// leader: convert to follower."
		n.becomeFollower(m.Term, m.From)
	}
	n.lead = m.From
	// Figure 2, Followers: hearing from the current leader resets the
	// election timer.
	n.resetElectionTimer()

	// Log replication adds the consistency check and appending here
	// (Figure 2, AppendEntries receiver rules 2-5). A heartbeat carries no
	// entries and PrevLogIndex 0, which every log matches.
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true})
}

// handleAppendResponse handles a follower's answer to AppendEntries. A
// response with a higher term was already handled in Step (the leader steps
// down). Log replication uses the rest to update nextIndex and matchIndex.
func (n *Node) handleAppendResponse(Message) {}

// ---- role changes ----

func (n *Node) becomeFollower(term, lead uint64) {
	if term > n.term {
		n.term = term
		n.vote = None // a new term: no vote cast yet
	}
	if n.role != Follower {
		n.resetElectionTimer() // leaders and candidates don't run this timer
	}
	n.role = Follower
	n.lead = lead
	n.votes = nil
}

func (n *Node) becomeCandidate() {
	// Figure 2, Candidates, on conversion to candidate: "Increment
	// currentTerm, Vote for self, Reset election timer, Send RequestVote
	// RPCs to all other servers" (the last step is in campaign).
	n.role = Candidate
	n.term++
	n.vote = n.id
	n.lead = None
	n.votes = map[uint64]bool{n.id: true}
	n.resetElectionTimer()
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.votes = nil
	n.heartbeatElapsed = 0
	// Figure 2, Leaders: "Upon election: send initial empty AppendEntries
	// RPCs (heartbeat) to each server."
	n.broadcastHeartbeat()
}

// resetElectionTimer restarts the election timer with a fresh random
// timeout in [electionTick, 2*electionTick). Different nodes pick different
// timeouts, so usually one of them times out first and wins before the
// others start competing (Raft section 5.2).
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.randomizedElectionTimeout = n.electionTick + n.rand.IntN(n.electionTick)
}

// ---- helpers ----

// send queues m with this node's ID and current term.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

func (n *Node) hardState() HardState {
	return HardState{Term: n.term, Vote: n.vote, Commit: n.commit}
}
