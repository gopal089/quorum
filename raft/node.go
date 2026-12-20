package raft

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/gopal089/quorum/internal/bugs"
)

// Rand is the source of randomness for election timeouts. *rand.Rand from
// math/rand/v2 satisfies it. Passing it in (instead of using a global random
// source) keeps raft deterministic: the same seed gives the same timeouts.
type Rand interface {
	// IntN returns a number in [0, n).
	IntN(n int) int
}

// DefaultMaxEntriesPerMsg is the default for Config.MaxEntriesPerMsg.
const DefaultMaxEntriesPerMsg = 64

// Config describes one node. To restart a node after a crash, pass the
// Snapshot, HardState and Entries it saved before the crash.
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
	// KeepEntries is how many entries before a snapshot Compact keeps in
	// memory. A follower that is only that far behind then catches up from
	// the log instead of needing the whole snapshot. Zero keeps none.
	KeepEntries uint64
	// HeartbeatTick is how many ticks a leader waits between AppendEntries
	// rounds (heartbeats, which also carry any entries a follower is missing).
	HeartbeatTick int
	// MaxEntriesPerMsg caps how many entries one AppendEntries carries, so a
	// follower that is far behind catches up in several bounded messages.
	// Zero means DefaultMaxEntriesPerMsg.
	MaxEntriesPerMsg int
	// PreVote makes a node whose election timer runs out first ask the
	// others whether they would vote for it, without raising its term
	// (Ongaro's thesis, section 9.6). Only if a majority says yes does it
	// start a real election. A node cut off by a partition therefore never
	// raises its term, and cannot disrupt a healthy leader when it returns.
	PreVote bool
	// CheckQuorum makes a leader step down if it has not heard from a
	// majority of the cluster within an election timeout (thesis 6.2), so
	// a leader cut off from the others stops acting as leader.
	CheckQuorum bool
	// Bugs switches on deliberately wrong behaviors, for tests that check
	// the test suite catches them. Always zero outside such tests.
	Bugs bugs.Set
	// Rand supplies randomness for election timeouts.
	Rand Rand

	// Snapshot is the latest snapshot saved before a restart, if any. The
	// caller must already have restored the state machine from it.
	Snapshot Snapshot
	// HardState is the persistent state saved before a restart. Zero for a
	// brand-new node.
	HardState HardState
	// Entries is the log saved before a restart: the entries after
	// Snapshot, starting at Snapshot.Index+1 (index 1 with no snapshot).
	Entries []Entry
	// Applied is the highest log index the state machine has already
	// applied. Zero means "apply every committed entry again", which is
	// right for a state machine that lives only in memory. It is raised to
	// Snapshot.Index, since the state machine starts from the snapshot.
	Applied uint64
}

var (
	// ErrNotLeader is returned by Propose on a node that is not the leader.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrEmptyProposal is returned by Propose for empty data. Empty entries
	// are reserved for the no-op a new leader appends.
	ErrEmptyProposal = errors.New("raft: proposal data must not be empty")
)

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
	maxMsgEntries int
	keepEntries   uint64
	preVote       bool
	checkQuorum   bool
	bugs          bugs.Set // planted bugs; zero in correct code
	rand          Rand

	role    Role
	term    uint64 // currentTerm (persistent)
	vote    uint64 // votedFor in term, or None (persistent)
	lead    uint64 // leader of the current term, if known
	commit  uint64 // commitIndex
	applied uint64 // lastApplied
	log     *raftLog

	// snapshot is the node's latest snapshot (empty if none). A leader sends
	// it to followers that need entries it has discarded.
	snapshot Snapshot
	// pendingSnap is a snapshot from the leader that the caller has not yet
	// saved and restored (handed out in Ready.Snapshot).
	pendingSnap Snapshot

	electionElapsed           int // ticks since the timer was last reset (followers, candidates)
	heartbeatElapsed          int // ticks since the last heartbeat (leader)
	randomizedElectionTimeout int // current timeout, in [electionTick, 2*electionTick)

	// votes holds the RequestVote responses a candidate has received in the
	// current term: true for granted, false for refused.
	votes map[uint64]bool
	// prs holds the leader's view of each follower (Figure 2, "Volatile
	// state on leaders"). Nil unless this node is the leader.
	prs map[uint64]*progress

	msgs          []Message // outbox, emptied by Advance
	prevHardState HardState // the HardState the caller last saved
	pending       *readyMark

	// ReadIndex (Ongaro's thesis, section 6.4). readSeq numbers the
	// leader's read rounds; waitingReads wait for the leader's first commit
	// in its term; pendingReads wait for a majority to answer their round;
	// readStates are ready, to be handed out in Ready.
	readSeq      uint64
	waitingReads []uint64
	pendingReads []pendingRead
	readStates   []ReadState
	// respContext is the Context of the message being handled, copied into
	// AppendEntries responses.
	respContext uint64
}

// pendingRead is a ReadIndex request waiting for a heartbeat round.
type pendingRead struct {
	id    uint64
	index uint64 // the commit index when it arrived
	seq   uint64 // the round that must reach a majority
}

// progress is what the leader knows about one follower's log.
type progress struct {
	// match is matchIndex: the highest index known to be replicated on the
	// follower. Only goes up.
	match uint64
	// next is nextIndex: the index of the next entry to send. It starts just
	// past the leader's log and moves back when the follower rejects.
	next uint64
	// snapWait counts down the ticks until the leader may send its snapshot
	// to this follower again; while it is above zero a snapshot is on its
	// way and the follower gets only heartbeats.
	snapWait int
	// readAck is the latest ReadIndex round the follower has answered.
	readAck uint64
	// active records that the follower answered since the last CheckQuorum.
	active bool
	// inflight records that an AppendEntries carrying entries was sent and
	// no answer has come yet.
	inflight bool
}

// readyMark remembers what the last Ready handed out, so Advance can mark
// exactly that work as done.
type readyMark struct {
	hardState HardState
	lastEntry uint64 // index of the last entry in Ready.Entries
	lastTerm  uint64 // and its term
	msgs      int    // number of messages in Ready.Messages
	applied   uint64 // index of the last entry in Ready.CommittedEntries
	snapIndex uint64 // index of Ready.Snapshot, 0 if none
	reads     int    // number of Ready.ReadStates
}

// NewNode creates a node from cfg. A new node starts as a follower in term
// HardState.Term.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	log, err := newRaftLog(cfg.Snapshot, cfg.Entries)
	if err != nil {
		return nil, err
	}
	hs := cfg.HardState
	if snap := cfg.Snapshot; !snap.IsEmpty() {
		// Everything in a snapshot is committed. A crash between saving a
		// snapshot from the leader and saving the HardState that came with
		// it can leave a saved commit index (and term) below the snapshot's.
		hs.Commit = max(hs.Commit, snap.Index)
		if hs.Term < snap.Term {
			// The node was in a term of at least snap.Term when it accepted
			// the snapshot, but that term never reached the disk, so neither
			// did any vote in it: no vote was sent, since votes are saved
			// before they are sent. Moving to snap.Term with no vote is safe.
			hs.Term, hs.Vote = snap.Term, None
		}
	}
	if hs.Commit > log.lastIndex() {
		return nil, fmt.Errorf("raft: HardState.Commit %d is past the last log index %d", hs.Commit, log.lastIndex())
	}
	if hs.Term < log.lastTerm() {
		return nil, fmt.Errorf("raft: HardState.Term %d is lower than the last entry's term %d", hs.Term, log.lastTerm())
	}
	if cfg.Applied > hs.Commit {
		return nil, fmt.Errorf("raft: Applied %d is past HardState.Commit %d", cfg.Applied, hs.Commit)
	}

	maxEntries := cfg.MaxEntriesPerMsg
	if maxEntries == 0 {
		maxEntries = DefaultMaxEntriesPerMsg
	}
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	n := &Node{
		id:            cfg.ID,
		peers:         peers,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		maxMsgEntries: maxEntries,
		keepEntries:   cfg.KeepEntries,
		preVote:       cfg.PreVote,
		checkQuorum:   cfg.CheckQuorum,
		bugs:          cfg.Bugs,
		rand:          cfg.Rand,
		role:          Follower,
		term:          hs.Term,
		vote:          hs.Vote,
		commit:        hs.Commit,
		applied:       max(cfg.Applied, cfg.Snapshot.Index),
		log:           log,
		snapshot:      cfg.Snapshot,
		prevHardState: cfg.HardState, // already on disk; any change above is saved by the first Ready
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
	if c.MaxEntriesPerMsg < 0 {
		return errors.New("raft: Config.MaxEntriesPerMsg must not be negative")
	}
	if c.Rand == nil {
		return errors.New("raft: Config.Rand is required")
	}
	if c.Snapshot.IsEmpty() && c.Snapshot.Term != 0 {
		return errors.New("raft: Config.Snapshot has a term but no index")
	}
	if v := c.HardState.Vote; v != None && !seen[v] {
		return fmt.Errorf("raft: HardState.Vote n%d is not in Config.Peers", v)
	}
	return nil
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	if n.role == Leader {
		for _, pr := range n.prs {
			if pr.snapWait > 0 {
				pr.snapWait--
			}
		}
		if n.checkQuorum {
			n.electionElapsed++
			if n.electionElapsed >= n.electionTick {
				n.electionElapsed = 0
				if !n.quorumActive() {
					// Thesis 6.2: "a leader steps down if an election timeout
					// elapses without a successful round of heartbeats to a
					// majority of its cluster".
					n.becomeFollower(n.term, None)
					return
				}
			}
		}
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTick {
			n.heartbeatElapsed = 0
			// Figure 2, Leaders: "repeat during idle periods to prevent
			// election timeouts". Our heartbeats also carry any entries a
			// follower is missing, which retries lost messages.
			n.broadcastAppend()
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
	n.respContext = m.Context
	switch m.Type {
	case MsgVote, MsgVoteResp, MsgApp, MsgAppResp, MsgSnap:
	case MsgPreVote:
		n.handlePreVote(m)
		return nil
	case MsgPreVoteResp:
		n.handlePreVoteResponse(m)
		return nil
	default:
		return fmt.Errorf("raft: n%d received a message of unknown type %d", n.id, m.Type)
	}

	switch {
	case m.Term > n.term:
		// Figure 2, All Servers: "If RPC request or response contains term
		// T > currentTerm: set currentTerm = T, convert to follower."
		lead := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From // only a leader sends AppendEntries and InstallSnapshot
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
			n.send(Message{Type: MsgAppResp, To: m.From, Success: false, Index: m.PrevLogIndex})
		case MsgSnap:
			// Figure 13, InstallSnapshot receiver rule 1: "Reply
			// immediately if term < currentTerm."
			n.send(Message{Type: MsgAppResp, To: m.From, Success: false, Index: m.Snapshot.Index})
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
	case MsgSnap:
		n.handleSnapshot(m)
	}
	return nil
}

// Propose appends data to the leader's log as a new entry in the current
// term and starts replicating it. It returns ErrNotLeader on any other node
// (the caller should retry with the leader) and ErrEmptyProposal for empty
// data.
//
// A nil error does not mean the entry will be committed: if this leader
// loses its leadership first, a later leader may overwrite the entry. The
// entry is committed when it shows up in Ready.CommittedEntries.
func (n *Node) Propose(data []byte) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	if len(data) == 0 {
		return ErrEmptyProposal
	}
	n.appendEntry(bytes.Clone(data))
	n.sendNewEntries()
	return nil
}

// ReadIndex asks for a point from which the leader can answer a read
// without adding it to the log, yet linearizably (Raft section 8; Ongaro's
// thesis, section 6.4). id is the caller's name for the request. When the
// request is ready it comes out of Ready.ReadStates with an Index: the
// caller answers it from the state machine once it has applied that entry.
//
// The steps, from the thesis:
//
//  1. The leader must have committed an entry from its own term (its
//     no-op); until then it does not know the latest commit index, and
//     the request waits.
//  2. It records its commit index as the request's read index.
//  3. It sends a heartbeat round and waits for a majority to answer. That
//     proves no other node had become leader when the request arrived, so
//     no write newer than the read index can have committed yet.
//  4. The caller waits until it has applied the read index, then reads.
//
// It returns ErrNotLeader on any other node. If the node stops being the
// leader before step 3 finishes, the request is dropped without a
// ReadState; the caller notices the change of leadership (Status) and
// retries elsewhere.
func (n *Node) ReadIndex(id uint64) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	if n.log.term(n.commit) != n.term {
		n.waitingReads = append(n.waitingReads, id) // step 1
		return nil
	}
	n.startReads([]uint64{id})
	return nil
}

// startReads does steps 2 and 3 of ReadIndex for requests ids.
func (n *Node) startReads(ids []uint64) {
	if len(n.peers) == 1 || n.bugs.Has(bugs.ReadWithoutHeartbeat) { // planted bug (f) skips step 3
		for _, id := range ids {
			n.readStates = append(n.readStates, ReadState{ID: id, Index: n.commit})
		}
		return
	}
	n.readSeq++
	for _, id := range ids {
		n.pendingReads = append(n.pendingReads, pendingRead{id: id, index: n.commit, seq: n.readSeq})
	}
	n.broadcastAppend() // carries Context = readSeq
}

// confirmReads moves pending reads whose heartbeat round a majority has
// answered (counting the leader itself) to readStates.
func (n *Node) confirmReads() {
	for len(n.pendingReads) > 0 {
		r := n.pendingReads[0]
		acks := 1
		for _, pr := range n.prs {
			if pr.readAck >= r.seq {
				acks++
			}
		}
		if acks < n.quorum() {
			return // later reads have later rounds: they are not confirmed either
		}
		n.readStates = append(n.readStates, ReadState{ID: r.id, Index: r.index})
		n.pendingReads = n.pendingReads[1:]
	}
}

// HasReady reports whether Ready would return any work.
func (n *Node) HasReady() bool {
	return !n.pendingSnap.IsEmpty() || len(n.readStates) > 0 ||
		n.hardState() != n.prevHardState ||
		n.log.stable < n.log.lastIndex() ||
		len(n.msgs) > 0 ||
		n.commit > n.applied
}

// Ready returns the work the caller must do now. See the Ready type for the
// required order. Calling Ready again before Advance returns the same work
// plus anything new; Advance then marks all of it as done.
func (n *Node) Ready() Ready {
	applied := n.applied
	rd := Ready{
		Snapshot:   n.pendingSnap,
		Entries:    n.log.unstableEntries(),
		Messages:   slices.Clone(n.msgs),
		ReadStates: slices.Clone(n.readStates),
	}
	if !rd.Snapshot.IsEmpty() {
		applied = max(applied, rd.Snapshot.Index) // the snapshot replaces the entries it covers
	}
	rd.CommittedEntries = n.log.slice(applied, n.commit)
	if hs := n.hardState(); hs != n.prevHardState {
		rd.HardState = hs
	}
	mark := &readyMark{hardState: rd.HardState, msgs: len(rd.Messages), applied: applied,
		snapIndex: rd.Snapshot.Index, reads: len(rd.ReadStates)}
	if len(rd.Entries) > 0 {
		last := rd.Entries[len(rd.Entries)-1]
		mark.lastEntry, mark.lastTerm = last.Index, last.Term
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
	if p.snapIndex != 0 && n.pendingSnap.Index == p.snapIndex {
		n.pendingSnap = Snapshot{}
	}
	n.log.stableTo(p.lastEntry, p.lastTerm)
	n.msgs = slices.Clone(n.msgs[p.msgs:])
	n.readStates = slices.Clone(n.readStates[p.reads:])
	// Figure 2, All Servers: "If commitIndex > lastApplied: increment
	// lastApplied, apply log[lastApplied] to state machine."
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
		Applied:   n.applied,
		LastIndex: n.log.lastIndex(),
		LastTerm:  n.log.lastTerm(),

		SnapshotIndex: n.snapshot.Index,
		SnapshotTerm:  n.snapshot.Term,
		FirstIndex:    n.log.offset + 1,
	}
}

// ErrCompacted is returned by Compact for an index the node's snapshot
// already covers.
var ErrCompacted = errors.New("raft: index is already covered by the snapshot")

// Compact records that data is the state machine's state after applying
// every entry up to index, and discards those entries from the log (Raft
// section 7), except the last Config.KeepEntries of them. index must
// already be applied. It returns the new snapshot, which the caller must
// save durably; raft keeps it too, to send to followers that fall too far
// behind. Raft does not copy data, so the caller must not change it
// afterwards.
func (n *Node) Compact(index uint64, data []byte) (Snapshot, error) {
	if index <= n.snapshot.Index {
		return Snapshot{}, fmt.Errorf("%w: compact to %d, snapshot is at %d", ErrCompacted, index, n.snapshot.Index)
	}
	if index > n.applied {
		return Snapshot{}, fmt.Errorf("raft: cannot compact to %d: only %d entries are applied", index, n.applied)
	}
	snap := Snapshot{Index: index, Term: n.log.term(index), Data: data}
	n.snapshot = snap
	if keepFrom := index - min(index, n.keepEntries); keepFrom > n.log.offset {
		n.log.compact(keepFrom)
	}
	return snap, nil
}

// ---- elections (Raft section 5.2) ----

// campaign starts an election, or with PreVote first asks the others
// whether it could win one.
func (n *Node) campaign() {
	if !n.preVote {
		n.startElection()
		return
	}
	n.becomePreCandidate()
	if n.wonElection() { // a one-node cluster needs no one else
		n.startElection()
		return
	}
	for _, p := range n.peers {
		if p != n.id {
			// The term it would campaign in; its own term stays as it is.
			n.msgs = append(n.msgs, Message{Type: MsgPreVote, From: n.id, To: p, Term: n.term + 1,
				LastLogIndex: n.log.lastIndex(), LastLogTerm: n.log.lastTerm()})
		}
	}
}

// handlePreVote answers a pre-vote. It grants it if a real vote could be
// granted (same log rule as RequestVote, and a term newer than ours) and
// this node has not heard from a leader within the minimum election
// timeout (thesis 9.6): a node that just heard from a working leader does
// not help anyone replace it. Nothing about this node changes.
func (n *Node) handlePreVote(m Message) {
	inLease := n.role == Leader || (n.lead != None && n.electionElapsed < n.electionTick)
	grant := m.Term > n.term && !inLease && n.log.isUpToDate(m.LastLogIndex, m.LastLogTerm)
	term := n.term
	if grant {
		term = m.Term // a grant speaks of the term the candidate asked about
	}
	n.msgs = append(n.msgs, Message{Type: MsgPreVoteResp, From: n.id, To: m.From, Term: term, VoteGranted: grant})
}

// handlePreVoteResponse counts a pre-vote. With a majority, the
// pre-candidate starts a real election.
func (n *Node) handlePreVoteResponse(m Message) {
	if !m.VoteGranted && m.Term > n.term {
		// The voter is in a newer term: catch up with it.
		n.becomeFollower(m.Term, None)
		return
	}
	if n.role != PreCandidate || (m.VoteGranted && m.Term != n.term+1) {
		return // late, or for another round
	}
	n.votes[m.From] = m.VoteGranted
	if n.wonElection() {
		n.startElection()
	}
}

// startElection turns this node into a candidate and asks every peer for a
// vote.
func (n *Node) startElection() {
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
	canVote := n.vote == None || n.vote == m.From ||
		(n.bugs.Has(bugs.DoubleVote) && n.role == Follower) // planted bug (c)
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

// quorumActive reports whether a majority (counting the leader) answered
// since the last check, and starts a new check period.
func (n *Node) quorumActive() bool {
	active := 1
	for _, pr := range n.prs {
		if pr.active {
			active++
		}
		pr.active = false
	}
	return active >= n.quorum()
}

// quorum is the number of nodes that make a majority.
func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

// ---- log replication (Raft sections 5.3 and 5.4) ----

// appendEntry adds an entry from the current term to the leader's own log.
func (n *Node) appendEntry(data []byte) {
	n.log.append(Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: data})
	// The leader's own log counts toward the majority. Counting it before
	// the entry is on disk is safe: Ready hands the entry out for saving
	// before any message that could lead to its commit is sent, and
	// committed entries are applied only after that save.
	n.maybeCommit() // a one-node cluster commits right away
}

// broadcastAppend sends AppendEntries to every follower.
func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// sendNewEntries sends a new entry to the followers that have no
// AppendEntries with entries waiting for an answer. The others get it with
// the next batch, sent when their answer arrives (handleAppendResponse), or
// with the next heartbeat. Sending on every proposal instead would resend
// a follower's whole unanswered window each time: under many concurrent
// writes a follower then receives the same entries dozens of times, falls
// behind, and answers too late.
func (n *Node) sendNewEntries() {
	for _, p := range n.peers {
		if p != n.id && !n.prs[p].inflight {
			n.sendAppend(p)
		}
	}
}

// sendAppend sends one AppendEntries to follower to: the entries from its
// nextIndex on (at most maxMsgEntries of them), with the entry just before
// them as the consistency check. With nothing to send it is a heartbeat.
func (n *Node) sendAppend(to uint64) {
	pr := n.prs[to]
	prev := pr.next - 1
	if n.log.compacted(prev) {
		n.sendSnapshot(to, pr)
		return
	}
	entries := n.log.slice(prev, prev+uint64(n.maxMsgEntries))
	pr.inflight = len(entries) > 0
	n.send(Message{
		Type:         MsgApp,
		To:           to,
		PrevLogIndex: prev,
		PrevLogTerm:  n.log.term(prev),
		Entries:      entries,
		LeaderCommit: n.commit,
		Context:      n.readSeq,
	})
}

// sendSnapshot sends the leader's snapshot to a follower that needs entries
// the leader has already discarded (Raft section 7). A snapshot can be big,
// so it is not resent on every heartbeat: while one is on its way, the
// follower gets plain heartbeats (which keep it from starting an election),
// and the snapshot goes out again only if no answer came within an election
// timeout. The heartbeat's prevLogIndex is the snapshot's last index: a
// follower that has installed the snapshot accepts it, one that has not
// rejects it, and the leader ignores that rejection while it waits.
func (n *Node) sendSnapshot(to uint64, pr *progress) {
	if pr.snapWait > 0 {
		n.send(Message{
			Type: MsgApp, To: to, PrevLogIndex: n.snapshot.Index, PrevLogTerm: n.snapshot.Term,
			LeaderCommit: n.commit, Context: n.readSeq,
		})
		return
	}
	pr.snapWait = n.electionTick
	n.send(Message{Type: MsgSnap, To: to, Snapshot: n.snapshot, Context: n.readSeq})
}

// handleSnapshot handles an InstallSnapshot from the leader of the current
// term (Figure 13, receiver rules). Rules 2 to 5 (chunks) are the transport's
// job: the snapshot arrives whole.
func (n *Node) handleSnapshot(m Message) {
	switch n.role {
	case Leader:
		// As in handleAppendEntries: another leader in our term cannot be.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: false, Index: m.Snapshot.Index})
		return
	case Candidate, PreCandidate:
		n.becomeFollower(m.Term, m.From)
	}
	n.lead = m.From
	n.resetElectionTimer()

	snap := m.Snapshot
	if snap.Index <= n.commit {
		// Everything the snapshot covers is already committed here, and
		// committed entries match the leader's. Report how far we match.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Index: n.commit})
		return
	}
	// Rules 6 and 7: keep the entries after the snapshot if they follow
	// it, otherwise discard the whole log. Rule 8 ("Reset state machine
	// using snapshot contents") is the caller's, via Ready.Snapshot.
	n.log.restore(snap)
	n.snapshot = snap
	n.pendingSnap = snap
	n.commit = snap.Index
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Index: snap.Index})
}

// handleAppendEntries handles an AppendEntries from the leader of the
// current term.
func (n *Node) handleAppendEntries(m Message) {
	switch n.role {
	case Leader:
		// Another leader in our own term would break Election Safety. It
		// cannot happen while every node follows the voting rules; refuse.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: false, Index: m.PrevLogIndex})
		return
	case Candidate, PreCandidate:
		// Figure 2, Candidates: "If AppendEntries RPC received from new
		// leader: convert to follower."
		n.becomeFollower(m.Term, m.From)
	}
	n.lead = m.From
	// Figure 2, Followers: hearing from the current leader resets the
	// election timer.
	n.resetElectionTimer()

	if n.log.compacted(m.PrevLogIndex) {
		// A late or duplicated message about entries our snapshot already
		// covers. Those entries are committed, and committed entries match
		// the leader's log, so we match it at least up to our commit index.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Index: n.commit})
		return
	}

	// Figure 2, AppendEntries receiver rule 2: "Reply false if log doesn't
	// contain an entry at prevLogIndex whose term matches prevLogTerm."
	matches := n.log.matchTerm(m.PrevLogIndex, m.PrevLogTerm)
	if n.bugs.Has(bugs.SkipPrevLogCheck) { // planted bug (b): ignore prevLogTerm
		matches = m.PrevLogIndex <= n.log.lastIndex()
	}
	if !matches {
		conflictIndex, conflictTerm := n.conflictHint(m.PrevLogIndex)
		n.send(Message{
			Type: MsgAppResp, To: m.From, Success: false, Index: m.PrevLogIndex,
			ConflictIndex: conflictIndex, ConflictTerm: conflictTerm,
		})
		return
	}

	// Receiver rules 3 and 4: drop conflicting entries, append new ones.
	lastNew := n.log.maybeAppend(m.PrevLogIndex, m.Entries)

	// Receiver rule 5: "If leaderCommit > commitIndex, set commitIndex =
	// min(leaderCommit, index of last new entry)." Only entries this message
	// proved to match the leader's log can be marked committed; anything
	// after lastNew may still be a stale leftover.
	if c := min(m.LeaderCommit, lastNew); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Index: lastNew})
}

// conflictHint tells the leader where to back up to after rejecting
// prevIndex, so it can skip a whole term of mismatched entries in one round
// trip instead of one entry per round trip (section 5.3, the optimization
// described at the end).
func (n *Node) conflictHint(prevIndex uint64) (index, term uint64) {
	if prevIndex > n.log.lastIndex() {
		// Our log is too short: the leader should start right after it.
		return n.log.lastIndex() + 1, 0
	}
	term = n.log.term(prevIndex)
	return n.log.firstIndexOfTerm(prevIndex, term), term
}

// handleAppendResponse updates the leader's view of one follower.
func (n *Node) handleAppendResponse(m Message) {
	if n.role != Leader {
		return
	}
	pr := n.prs[m.From]
	pr.active = true
	pr.inflight = false // the follower answered; it may get the next batch
	// Any answer in our term, success or not, shows the follower still
	// takes us as leader as of the read round it echoes.
	if m.Context > pr.readAck {
		pr.readAck = m.Context
		n.confirmReads()
	}

	if m.Success {
		// Figure 2, Leaders: "If successful: update nextIndex and matchIndex
		// for follower." Responses can arrive out of order, so only move
		// forward.
		pr.snapWait = 0 // the follower has caught up past any snapshot we sent
		if m.Index > pr.match {
			pr.match = m.Index
			n.maybeCommit()
		}
		pr.next = max(pr.next, m.Index+1)
		if pr.next <= n.log.lastIndex() {
			n.sendAppend(m.From) // keep going while the follower is behind
		}
		return
	}

	// Figure 2, Leaders: "If AppendEntries fails because of log
	// inconsistency: decrement nextIndex and retry." A rejection of
	// anything but our latest probe is stale: we already moved on.
	if m.Index != pr.next-1 {
		return
	}
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		// If we also have entries from the follower's conflicting term,
		// our logs agree up to our last entry of that term.
		if last := n.log.lastIndexOfTerm(m.ConflictTerm); last != 0 {
			next = last + 1
		}
	}
	// Move back by at least one entry, never below what is known to match.
	pr.next = max(min(next, m.Index), pr.match+1, 1)
	n.sendAppend(m.From)
}

// maybeCommit advances commitIndex as far as the commit rule allows and
// reports whether it moved.
func (n *Node) maybeCommit() bool {
	matches := make([]uint64, 0, len(n.peers))
	for _, p := range n.peers {
		if p == n.id {
			matches = append(matches, n.log.lastIndex())
		} else {
			matches = append(matches, n.prs[p].match)
		}
	}
	slices.Sort(matches)
	// The highest index that a majority has reached.
	majority := matches[len(matches)-n.quorum()]

	// Figure 2, Leaders: "If there exists an N such that N > commitIndex, a
	// majority of matchIndex[i] >= N, and log[N].term == currentTerm: set
	// commitIndex = N." The term check is what Figure 8 is about: an entry
	// from an earlier term can sit on a majority and still be overwritten,
	// so it is committed only indirectly, by committing a later entry from
	// the current term (section 5.4.2). Terms never go down along the log,
	// so if log[majority] is from an older term, every smaller N is too.
	currentTerm := n.log.term(majority) == n.term || n.bugs.Has(bugs.CommitOldTerm) // planted bug (a)
	if majority > n.commit && currentTerm {
		n.commit = majority
		if len(n.waitingReads) > 0 {
			// ReadIndex step 1 is done: this term has a committed entry.
			waiting := n.waitingReads
			n.waitingReads = nil
			n.startReads(waiting)
		}
		return true
	}
	return false
}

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
	n.prs = nil
	n.dropReads()
}

// dropReads forgets the ReadIndex requests that are not confirmed yet: a
// node that is no longer the leader cannot confirm them. Ready ones stay;
// their read points were confirmed.
func (n *Node) dropReads() {
	n.waitingReads, n.pendingReads = nil, nil
}

func (n *Node) becomePreCandidate() {
	// Like a candidate, but in the same term and with the same vote.
	n.role = PreCandidate
	n.lead = None
	n.votes = map[uint64]bool{n.id: true}
	n.resetElectionTimer()
	n.prs = nil
	n.dropReads()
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
	n.prs = nil
	n.dropReads()
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.votes = nil
	n.heartbeatElapsed = 0
	n.electionElapsed = 0 // with CheckQuorum, the first check is an election timeout away

	// Figure 2, "Volatile state on leaders (reinitialized after election)":
	// nextIndex starts just past the leader's last entry, matchIndex at 0.
	n.prs = make(map[uint64]*progress, len(n.peers)-1)
	for _, p := range n.peers {
		if p != n.id {
			n.prs[p] = &progress{next: n.log.lastIndex() + 1}
		}
	}

	// Section 8: "each leader commit[s] a blank no-op entry into the log at
	// the start of its term." Entries from earlier terms can only be
	// committed together with an entry from the current term (Figure 8);
	// the no-op gives the new leader one right away, so earlier entries do
	// not wait for the next client write.
	n.appendEntry(nil)

	// Figure 2, Leaders: "Upon election: send initial empty AppendEntries
	// RPCs (heartbeat) to each server." Ours carries the no-op.
	n.broadcastAppend()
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

// send queues m with this node's ID and current term. A response to
// AppendEntries or InstallSnapshot echoes the request's Context.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	if m.Type == MsgAppResp {
		m.Context = n.respContext
	}
	n.msgs = append(n.msgs, m)
}

func (n *Node) hardState() HardState {
	return HardState{Term: n.term, Vote: n.vote, Commit: n.commit}
}
