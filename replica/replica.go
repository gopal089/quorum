// Package replica is one node's copy of the replicated key-value store: a
// Raft node plus the kv.Store it applies committed commands to. It turns
// client commands into log entries and answers each one once its entry has
// been committed and applied.
//
// Like raft.Node, a Replica does no I/O, reads no clock and starts no
// goroutines. Its caller supplies time (Tick), messages (Step), requests
// (Submit), and the disk and network (HandleReady). server/ drives it with
// real time, a real disk and gRPC; sim/ drives it with simulated ones. Both
// run exactly this code, so what the simulator tests is what the server
// runs.
package replica

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
)

// ErrProposalDropped means the node stopped being the leader (or moved to
// another term) before the request's log entry was committed. The entry may
// still be committed by the next leader, or it may be overwritten; retrying
// with the same client ID and sequence number is safe either way.
var ErrProposalDropped = errors.New("replica: leadership changed before the request committed; retry it")

// NotLeaderError is the answer to a request submitted to a node that is not
// the leader. Only the leader can add entries to the log.
type NotLeaderError struct {
	Leader uint64 // the leader this node knows of, or 0 if none
}

func (e *NotLeaderError) Error() string {
	if e.Leader == raft.None {
		return "replica: no leader is known right now; retry shortly"
	}
	return fmt.Sprintf("replica: not the leader; the leader is n%d", e.Leader)
}

// Ticket is the caller's handle for one submitted request. The caller picks
// it; a Response carries it back.
type Ticket uint64

// Response is the answer to one submitted request.
type Response struct {
	Ticket Ticket
	Result kv.Result
	Err    error
}

// Persister saves Raft state durably: when a method returns nil, what it
// saved survives a crash, even a power cut. *storage.RaftStorage implements
// it.
type Persister interface {
	// Save saves the HardState (unless empty) and new log entries.
	Save(hs raft.HardState, entries []raft.Entry) error
	// SaveSnapshot saves a snapshot and may then discard the saved entries
	// it covers.
	SaveSnapshot(snap raft.Snapshot) error
}

// Sender hands messages to the network. It must not block.
type Sender interface {
	Send(msgs []raft.Message)
}

// Config configures a Replica.
type Config struct {
	// Raft configures the Raft node, including any state restored from disk.
	Raft raft.Config
	// Bugs switches on planted bugs, for tests only. They are passed on to
	// the Raft node too.
	Bugs bugs.Set
	// SnapshotEvery makes the replica take a snapshot of its key-value store
	// once that many entries have been applied since the last one, and
	// discard the log entries it covers, in memory and on disk (Raft
	// section 7). Zero means never: the log grows forever.
	SnapshotEvery uint64
	// LogReads sends GETs through the log like writes, instead of
	// answering them with ReadIndex. Both are linearizable; ReadIndex is
	// cheaper. The switch is for comparing the two.
	LogReads bool
}

// Replica is one node's copy of the key-value store, kept in step with the
// others through Raft. It is not safe for concurrent use.
type Replica struct {
	node          *raft.Node
	store         *kv.Store
	bugs          bugs.Set
	snapshotEvery uint64
	logReads      bool

	pending map[uint64]waiter // requests by the log index of their entry
	role    raft.Role         // leadership when pending was last checked
	term    uint64

	reads      map[uint64]readRequest // ReadIndex GETs waiting for their read point, by ticket
	readyReads []readyRead            // GETs with a read point, waiting for it to be applied
}

type readRequest struct {
	ticket Ticket
	key    string
}

type readyRead struct {
	readRequest
	index uint64 // answer once this entry is applied
}

type waiter struct {
	ticket Ticket
	term   uint64 // the term the entry was proposed in
}

// New creates a replica. Its key-value store starts from cfg.Raft.Snapshot
// (empty if none) and is rebuilt as the Raft node hands out the committed
// entries after it, which after a restart means replaying the saved log
// after the snapshot. The snapshot holds the exactly-once session table
// too, so that is rebuilt the same way.
func New(cfg Config) (*Replica, error) {
	rc := cfg.Raft
	rc.Bugs |= cfg.Bugs
	store := kv.NewStore()
	if snap := rc.Snapshot; !snap.IsEmpty() {
		if err := store.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("replica: restore snapshot %d: %w", snap.Index, err)
		}
	}
	node, err := raft.NewNode(rc)
	if err != nil {
		return nil, err
	}
	st := node.Status()
	return &Replica{
		node:          node,
		store:         store,
		bugs:          rc.Bugs,
		snapshotEvery: cfg.SnapshotEvery,
		logReads:      cfg.LogReads,
		pending:       make(map[uint64]waiter),
		reads:         make(map[uint64]readRequest),
		role:          st.Role,
		term:          st.Term,
	}, nil
}

// Tick advances the Raft node's clock by one tick.
func (r *Replica) Tick() { r.node.Tick() }

// Step delivers a message from another node.
func (r *Replica) Step(m raft.Message) error { return r.node.Step(m) }

// Status returns the Raft node's status.
func (r *Replica) Status() raft.Status { return r.node.Status() }

// Store returns the key-value store. Read it only from the goroutine that
// drives the replica, or through its own locking (kv.Store is safe for
// concurrent use).
func (r *Replica) Store() *kv.Store { return r.store }

// Pending returns how many submitted requests are waiting for an answer.
func (r *Replica) Pending() int { return len(r.pending) + len(r.reads) + len(r.readyReads) }

// Submit hands a client command to the replica. If it can be answered at
// once (the command is invalid, or this node is not the leader), the
// answer is returned. Otherwise the command becomes a new log entry, Submit
// returns nil, and the answer comes out of a later HandleReady once the
// entry is committed and applied, or once it is clear that it will not be
// (ErrProposalDropped).
//
// Writes go through the log. A GET is answered with ReadIndex (raft's
// Node.ReadIndex): the leader confirms with a heartbeat round that it is
// still the leader, waits until it has applied everything committed when
// the GET arrived, and then reads its own store. A leader cut off from
// the others does not know that it has been replaced, so it may not simply
// answer from its own memory. With Config.LogReads, GETs go through the log
// instead.
//
// A GET answered with ReadIndex is not recorded in the client's session
// (reads change nothing, so a retried GET can simply run again).
func (r *Replica) Submit(t Ticket, cmd kv.Command) *Response {
	data, err := cmd.MarshalBinary() // also validates
	if err != nil {
		return &Response{Ticket: t, Err: err}
	}
	st := r.node.Status()
	if st.Role != raft.Leader {
		return &Response{Ticket: t, Err: &NotLeaderError{Leader: st.Lead}}
	}
	if cmd.Op == kv.OpGet && r.bugs.Has(bugs.StaleRead) {
		// Planted bug (e): answer a read from this node's memory. A leader
		// that has been cut off keeps answering with old data while the
		// rest of the cluster, under a new leader, moves on.
		res, err := r.store.Apply(kv.Command{Op: kv.OpGet, Key: cmd.Key})
		return &Response{Ticket: t, Result: res, Err: err}
	}
	if cmd.Op == kv.OpGet && !r.logReads {
		if err := r.node.ReadIndex(uint64(t)); err != nil {
			return &Response{Ticket: t, Err: err}
		}
		r.reads[uint64(t)] = readRequest{ticket: t, key: cmd.Key}
		return nil
	}
	if err := r.node.Propose(data); err != nil {
		return &Response{Ticket: t, Err: err}
	}
	st = r.node.Status()
	r.pending[st.LastIndex] = waiter{ticket: t, term: st.Term}
	return nil
}

// Output is what one HandleReady produced.
type Output struct {
	// Responses answers submitted requests.
	Responses []Response
	// Applied lists the committed entries applied to the store, in order.
	Applied []raft.Entry
	// Installed is a snapshot from the leader that replaced the store's
	// state (before Applied), or empty.
	Installed raft.Snapshot
	// Taken is a snapshot this replica took of its own store (after
	// Applied), or empty.
	Taken raft.Snapshot
}

// HandleReady does the work the Raft node asks for, in the order Raft's
// safety depends on (CLAUDE.md, "Raft rules"):
//
//  1. Save a snapshot from the leader (if any), then the HardState and new
//     entries, with p, durably. A vote, an acknowledgment or an accepted
//     snapshot that is sent must never be forgotten in a crash, not even a
//     power cut, so nothing leaves the node before this succeeds.
//  2. Send the messages with s.
//  3. Restore the key-value store from the leader's snapshot (if any), then
//     apply the committed entries, answering the requests that were
//     waiting for them.
//  4. Tell Raft the work is done.
//
// Then, if SnapshotEvery entries have been applied since the last snapshot,
// it takes a new one: the store's state goes to p, and the log entries it
// covers are discarded.
//
// If saving fails, HandleReady stops and returns the error: the caller must
// stop the node, because it can no longer know what is on disk. An error
// applying an entry (an undecodable command) is also fatal: every replica
// would hit the same entry, and skipping it would make this one differ.
func (r *Replica) HandleReady(p Persister, s Sender) (Output, error) {
	var out Output
	if r.node.HasReady() {
		rd := r.node.Ready()
		if r.bugs.Has(bugs.SendBeforePersist) {
			s.Send(rd.Messages) // planted bug (d): too early
		}
		if !rd.Snapshot.IsEmpty() {
			if err := p.SaveSnapshot(rd.Snapshot); err != nil {
				return out, fmt.Errorf("replica: save snapshot %d from the leader: %w", rd.Snapshot.Index, err)
			}
		}
		if err := p.Save(rd.HardState, rd.Entries); err != nil {
			return out, fmt.Errorf("replica: save raft state: %w", err)
		}
		if !r.bugs.Has(bugs.SendBeforePersist) {
			s.Send(rd.Messages)
		}
		if !rd.Snapshot.IsEmpty() {
			// Figure 13, receiver rule 8: "Reset state machine using
			// snapshot contents." Requests waiting on entries the snapshot
			// covers can no longer learn their results here.
			if err := r.store.Restore(rd.Snapshot.Data); err != nil {
				return out, fmt.Errorf("replica: restore snapshot %d from the leader: %w", rd.Snapshot.Index, err)
			}
			out.Installed = rd.Snapshot
			out.Responses = append(out.Responses, r.dropUpTo(rd.Snapshot.Index)...)
		}
		for _, e := range rd.CommittedEntries {
			resp, err := r.apply(e)
			if err != nil {
				return out, err
			}
			out.Applied = append(out.Applied, e)
			if resp != nil {
				out.Responses = append(out.Responses, *resp)
			}
		}
		for _, rs := range rd.ReadStates {
			if req, ok := r.reads[rs.ID]; ok {
				delete(r.reads, rs.ID)
				r.readyReads = append(r.readyReads, readyRead{readRequest: req, index: rs.Index})
			}
		}
		r.node.Advance()
	}
	out.Responses = append(out.Responses, r.serveReads()...)
	out.Responses = append(out.Responses, r.dropStale()...)
	if err := r.maybeSnapshot(p, &out); err != nil {
		return out, err
	}
	return out, nil
}

// maybeSnapshot takes a snapshot once SnapshotEvery entries have been
// applied since the last one. The snapshot covers exactly the applied
// entries, so the store's state is exactly the snapshot's.
func (r *Replica) maybeSnapshot(p Persister, out *Output) error {
	st := r.node.Status()
	if r.snapshotEvery == 0 || st.Applied < st.SnapshotIndex+r.snapshotEvery {
		return nil
	}
	snap, err := r.node.Compact(st.Applied, r.store.Snapshot())
	if err != nil {
		return fmt.Errorf("replica: take a snapshot: %w", err)
	}
	if err := p.SaveSnapshot(snap); err != nil {
		return fmt.Errorf("replica: save snapshot %d: %w", snap.Index, err)
	}
	out.Taken = snap
	return nil
}

// serveReads answers the ReadIndex GETs whose read point has been applied,
// from the store (ReadIndex step 4).
func (r *Replica) serveReads() []Response {
	applied := r.node.Status().Applied
	var out []Response
	kept := r.readyReads[:0]
	for _, rr := range r.readyReads {
		if rr.index > applied {
			kept = append(kept, rr)
			continue
		}
		res, err := r.store.Apply(kv.Command{Op: kv.OpGet, Key: rr.key})
		out = append(out, Response{Ticket: rr.ticket, Result: res, Err: err})
	}
	r.readyReads = kept
	return out
}

// dropUpTo fails the waiting requests whose entries are at or below index.
func (r *Replica) dropUpTo(index uint64) []Response {
	var out []Response
	for _, idx := range slices.Sorted(maps.Keys(r.pending)) {
		if idx <= index {
			out = append(out, Response{Ticket: r.pending[idx].ticket, Err: ErrProposalDropped})
			delete(r.pending, idx)
		}
	}
	return out
}

// apply applies one committed entry and returns the answer for the request
// waiting on it, if it was submitted here.
func (r *Replica) apply(e raft.Entry) (*Response, error) {
	var res kv.Result
	var applyErr error
	if !e.IsNoop() {
		var cmd kv.Command
		if err := cmd.UnmarshalBinary(e.Data); err != nil {
			return nil, fmt.Errorf("replica: apply entry %d: %w", e.Index, err)
		}
		// An error here (such as a stale request) is a deterministic
		// outcome of the command, the same on every replica: it goes back
		// to the client and does not stop the node.
		res, applyErr = r.store.Apply(cmd)
	}
	w, ok := r.pending[e.Index]
	if !ok {
		return nil, nil
	}
	delete(r.pending, e.Index)
	if w.term != e.Term {
		// Another leader's entry took this index: ours was overwritten.
		return &Response{Ticket: w.ticket, Err: ErrProposalDropped}, nil
	}
	return &Response{Ticket: w.ticket, Result: res, Err: applyErr}, nil
}

// dropStale fails the waiting requests once this node is no longer the
// leader of the term they were proposed in: it can no longer be sure what
// happens to their entries.
func (r *Replica) dropStale() []Response {
	st := r.node.Status()
	if st.Role == r.role && st.Term == r.term {
		return nil
	}
	r.role, r.term = st.Role, st.Term
	var out []Response
	for _, idx := range slices.Sorted(maps.Keys(r.pending)) { // sorted: deterministic
		if w := r.pending[idx]; st.Role != raft.Leader || w.term != st.Term {
			delete(r.pending, idx)
			out = append(out, Response{Ticket: w.ticket, Err: ErrProposalDropped})
		}
	}
	// Raft forgets unconfirmed reads when leadership changes. Reads with a
	// confirmed read point stay: answering them later is still correct.
	for _, id := range slices.Sorted(maps.Keys(r.reads)) {
		out = append(out, Response{Ticket: r.reads[id].ticket, Err: ErrProposalDropped})
		delete(r.reads, id)
	}
	return out
}

// DropAll fails every waiting request with err, for a node that is
// shutting down.
func (r *Replica) DropAll(err error) []Response {
	var out []Response
	for _, idx := range slices.Sorted(maps.Keys(r.pending)) {
		out = append(out, Response{Ticket: r.pending[idx].ticket, Err: err})
		delete(r.pending, idx)
	}
	for _, id := range slices.Sorted(maps.Keys(r.reads)) {
		out = append(out, Response{Ticket: r.reads[id].ticket, Err: err})
		delete(r.reads, id)
	}
	for _, rr := range r.readyReads {
		out = append(out, Response{Ticket: rr.ticket, Err: err})
	}
	r.readyReads = nil
	return out
}
