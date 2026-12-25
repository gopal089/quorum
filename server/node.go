package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/storage"
	"github.com/gopal089/quorum/transport"
)

// maxBatch is how many already-waiting events the loop handles before it
// processes a Ready, so one fsync covers many proposals and messages.
const maxBatch = 256

// node runs one replica.Machine for real: with a disk, a network, a clock,
// and requests from many goroutines at once. Every kind of server is a node
// with an HTTP API around it.
type node[C, R any] struct {
	cfg       Config
	log       *slog.Logger
	storage   *storage.RaftStorage
	transport *transport.Transport // nil when the cluster is just this node

	// The loop goroutine owns machine, waiting, nextTicket and
	// lastLeadership. Everyone else talks to it through these channels.
	machine   *replica.Machine[C, R]
	persister persister
	sender    sender
	propc     chan *proposal[C, R]
	recvc     chan raft.Message
	stopc     chan struct{}
	done      chan struct{}
	err       error // why the loop stopped, if it failed; read after done is closed

	waiting        map[replica.Ticket]*proposal[C, R] // requests submitted to machine, not yet answered
	nextTicket     replica.Ticket
	lastLeadership leadership

	// What makes one kind of server different from another, set before start.
	//
	// replicates says what the state is, for the help text of a metric.
	// changed, if set, is called by the loop whenever the state may have
	// changed; it may read the state, which belongs to the loop, and an
	// error stops the node. ownMetrics, if set, adds to the metrics page.
	replicates string
	changed    func() error
	ownMetrics func(io.Writer)

	status  atomic.Pointer[raft.Status] // published by the loop for readers
	metrics metrics

	closeOnce sync.Once
	closeErr  error
}

// persister saves Raft state durably. *storage.RaftStorage implements it.
type persister = replica.Persister

// sender hands messages to the network. *transport.Transport implements it.
type sender = replica.Sender

type noSender struct{}

func (noSender) Send([]raft.Message) {}

// leadership is the (role, term) pair the loop last saw.
type leadership struct {
	role raft.Role
	term uint64
	lead uint64
}

// proposal is a client request on its way through the loop.
type proposal[C, R any] struct {
	cmd  C
	done chan proposalResult[R]
}

type proposalResult[R any] struct {
	res R
	err error
}

// newNode opens the data directory, rebuilds the Raft node and its state
// from what was saved there (build makes the machine), and connects to the
// other nodes. The node does nothing until start.
func newNode[C, R any](cfg Config, build func(replica.Config) (*replica.Machine[C, R], error)) (*node[C, R], error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	log := cfg.Logger.With("node", fmt.Sprintf("n%d", cfg.ID))

	if err := ensureDir(cfg.DataDir); err != nil {
		return nil, err
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, legacyWALFileName)); err == nil {
		log.Warn("ignoring a log from the older single-server version", "file", legacyWALFileName)
	}
	path := filepath.Join(cfg.DataDir, WALFileName)
	store, err := storage.OpenRaftStorage(path)
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	if rec := store.Recovery(); rec.TruncatedBytes > 0 {
		log.Warn("cut off damaged end of the Raft log", "bytes", rec.TruncatedBytes, "reason", rec.Reason)
	}
	hs, entries := store.InitialState()
	snap := store.Snapshot()
	machine, err := build(replica.Config{
		Raft: raft.Config{
			ID:               cfg.ID,
			Peers:            slices.Sorted(maps.Keys(cfg.Peers)),
			ElectionTick:     cfg.ElectionTick,
			HeartbeatTick:    cfg.HeartbeatTick,
			MaxEntriesPerMsg: cfg.MaxEntriesPerMsg,
			Rand:             rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
			KeepEntries:      cfg.SnapshotKeep,
			PreVote:          !cfg.DisablePreVote,
			CheckQuorum:      !cfg.DisableCheckQuorum,
			Snapshot:         snap,
			HardState:        hs,
			Entries:          entries,
		},
		Bugs:          cfg.bugs,
		SnapshotEvery: cfg.SnapshotEvery,
		LogReads:      cfg.LogReads,
	})
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("server: restore raft node from %s: %w", path, err)
	}

	n := &node[C, R]{
		cfg:       cfg,
		log:       log,
		storage:   store,
		machine:   machine,
		persister: store,
		sender:    noSender{},
		propc:     make(chan *proposal[C, R], 64),
		recvc:     make(chan raft.Message, 1024),
		stopc:     make(chan struct{}),
		done:      make(chan struct{}),
		waiting:   make(map[replica.Ticket]*proposal[C, R]),

		replicates: "key-value store",
	}
	if len(cfg.Peers) > 1 {
		t, err := transport.New(transport.Config{
			ID: cfg.ID, Peers: cfg.Peers, Listener: cfg.RaftListener,
			Deliver: n.deliver, Logger: log,
			// Retry a restarted peer well within the shortest election
			// timeout, so it hears from the leader before it starts a
			// needless election.
			MaxRetryDelay: cfg.TickInterval * time.Duration(cfg.ElectionTick) / 2,
		})
		if err != nil {
			store.Close()
			return nil, fmt.Errorf("server: %w", err)
		}
		n.transport, n.sender = t, t
	}
	if cfg.wrapPersister != nil {
		n.persister = cfg.wrapPersister(n.persister)
	}
	if cfg.wrapSender != nil {
		n.sender = cfg.wrapSender(n.sender)
	}
	st := machine.Status()
	n.status.Store(&st)
	n.metrics.walBytes.Store(store.WALSize())
	n.lastLeadership = leadership{st.Role, st.Term, st.Lead}
	log.Info("raft node started", "term", st.Term, "vote", st.Vote, "snapshot", snap.Index,
		"log_entries", len(entries), "commit", st.Commit, "cluster_size", len(cfg.Peers))
	return n, nil
}

// start starts the node's loop.
func (n *node[C, R]) start() { go n.run() }

// abandon closes a node that was never started.
func (n *node[C, R]) abandon() {
	if n.transport != nil {
		n.transport.Close()
	}
	n.storage.Close()
}

// run is the node's loop. It is the only goroutine that touches the
// machine. Each turn it handles one event (a tick, a message from another
// node, or a client request), then any further events that are already
// waiting, then the resulting Ready.
//
// All the decisions (what goes in the log, in which order things are saved,
// sent and applied, which request gets which answer) are made by the
// machine, the same code the simulator tests. The loop only supplies real
// time, the real disk and the real network.
func (n *node[C, R]) run() {
	defer close(n.done)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.machine.Tick()
		case m := <-n.recvc:
			n.step(m)
		case p := <-n.propc:
			n.submit(p)
		case <-n.stopc:
			n.answer(n.machine.DropAll(ErrClosed))
			n.failWaiting(ErrClosed)
			return
		}
		n.drain()
		out, err := n.machine.HandleReady(n.persister, n.sender)
		if err == nil && n.changed != nil && (len(out.Applied) > 0 || !out.Installed.IsEmpty()) {
			// Before anybody gets an answer, so that whoever has asked for a
			// change sees it.
			err = n.changed()
		}
		n.answer(out.Responses)
		if !out.Taken.IsEmpty() {
			n.metrics.snapshotsTaken.Add(1)
			n.log.Info("took a snapshot", "index", out.Taken.Index, "bytes", len(out.Taken.Data))
		}
		if !out.Installed.IsEmpty() {
			n.metrics.snapshotsInstalled.Add(1)
			n.log.Info("installed a snapshot from the leader", "index", out.Installed.Index, "bytes", len(out.Installed.Data))
		}
		n.metrics.walBytes.Store(n.storage.WALSize())
		if err != nil {
			n.fail(err)
			return
		}
		n.afterReady()
	}
}

// fail records why the loop stops and tells everyone who is waiting.
func (n *node[C, R]) fail(err error) {
	n.log.Error("raft node stopped: it is not safe to continue", "err", err)
	n.err = err
	n.failWaiting(fmt.Errorf("server: node stopped: %w", err))
}

// drain handles events that are already waiting, without blocking.
func (n *node[C, R]) drain() {
	for range maxBatch {
		select {
		case m := <-n.recvc:
			n.step(m)
		case p := <-n.propc:
			n.submit(p)
		default:
			return
		}
	}
}

func (n *node[C, R]) step(m raft.Message) {
	if err := n.machine.Step(m); err != nil {
		n.log.Warn("dropped a message that does not belong to this cluster", "err", err)
	}
}

// submit hands a client request to the machine.
func (n *node[C, R]) submit(p *proposal[C, R]) {
	n.nextTicket++
	t := n.nextTicket
	n.waiting[t] = p
	if resp := n.machine.Submit(t, p.cmd); resp != nil {
		n.answer([]replica.ResponseOf[R]{*resp})
	}
}

// answer sends each response to the request it belongs to.
func (n *node[C, R]) answer(responses []replica.ResponseOf[R]) {
	for _, r := range responses {
		p, ok := n.waiting[r.Ticket]
		if !ok {
			continue
		}
		delete(n.waiting, r.Ticket)
		err := r.Err
		var nl *replica.NotLeaderError
		if errors.As(err, &nl) {
			err = &NotLeaderError{Leader: nl.Leader, LeaderURL: n.cfg.ClientURLs[nl.Leader]}
		}
		p.done <- proposalResult[R]{res: r.Result, err: err}
	}
}

// afterReady publishes the node's status and logs changes of leadership.
func (n *node[C, R]) afterReady() {
	st := n.machine.Status()
	n.status.Store(&st)
	now := leadership{st.Role, st.Term, st.Lead}
	if now == n.lastLeadership {
		return
	}
	if st.Term > n.lastLeadership.term && st.Vote == n.cfg.ID {
		// A node votes for itself in a newer term only when it starts an
		// election (a one-node cluster wins it in the same step).
		n.metrics.elections.Add(1)
	}
	prev := n.lastLeadership
	n.lastLeadership = now
	switch {
	case st.Role == raft.Leader:
		n.log.Info("became leader", "term", st.Term)
	case st.Role == raft.Candidate && prev.role != raft.Candidate:
		// Logged once per run of failed elections, not on every retry, so
		// a node cut off from the majority does not flood the log.
		n.log.Info("heard from no leader in time; starting an election", "term", st.Term)
	case st.Role == raft.PreCandidate && prev.role == raft.Follower:
		n.log.Info("heard from no leader in time; asking whether an election could be won (pre-vote)", "term", st.Term)
	case prev.role == raft.Leader && st.Term == prev.term:
		n.log.Warn("stepping down: no word from a majority of the cluster for an election timeout", "term", st.Term)
	case st.Lead != raft.None && st.Lead != prev.lead:
		n.log.Info("following", "leader", fmt.Sprintf("n%d", st.Lead), "term", st.Term)
	}
}

// failWaiting answers every request still waiting with err.
func (n *node[C, R]) failWaiting(err error) {
	for t, p := range n.waiting {
		delete(n.waiting, t)
		p.done <- proposalResult[R]{err: err}
	}
}

// do runs one command through the machine and records how long it took in
// latency. On a node that is not the leader it returns a *NotLeaderError at
// once. If ctx ends first, the command may or may not have been carried
// out.
func (n *node[C, R]) do(ctx context.Context, cmd C, latency *histogram) (R, error) {
	var none R
	start := time.Now()
	p := &proposal[C, R]{cmd: cmd, done: make(chan proposalResult[R], 1)}
	select {
	case n.propc <- p:
	case <-ctx.Done():
		return none, fmt.Errorf("server: %w", ctx.Err())
	case <-n.done:
		return none, n.stoppedErr()
	}
	select {
	case r := <-p.done:
		if r.err == nil {
			latency.observe(time.Since(start))
		}
		return r.res, r.err
	case <-ctx.Done():
		return none, fmt.Errorf("server: waiting for the request to commit: %w", ctx.Err())
	case <-n.done:
		return none, n.stoppedErr()
	}
}

// deliver hands a message from another node to the loop. The transport
// calls it.
func (n *node[C, R]) deliver(ctx context.Context, m raft.Message) error {
	select {
	case n.recvc <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return n.stoppedErr()
	}
}

// Done is closed when the node's loop stops, either because of Close or
// because of a failure that makes it unsafe to go on (such as a failed
// fsync). Err says which.
func (n *node[C, R]) Done() <-chan struct{} { return n.done }

// Err returns why the loop stopped, or nil if it is running or was closed
// normally.
func (n *node[C, R]) Err() error {
	select {
	case <-n.done:
		return n.err
	default:
		return nil
	}
}

func (n *node[C, R]) stoppedErr() error {
	if n.err != nil {
		return fmt.Errorf("server: node stopped: %w", n.err)
	}
	return ErrClosed
}

// Close stops the node: the loop first (so nothing new is saved or sent),
// then the transport, then the storage. Calling it again returns the first
// result.
func (n *node[C, R]) Close() error {
	n.closeOnce.Do(func() {
		close(n.stopc)
		<-n.done
		if n.transport != nil {
			n.transport.Close()
		}
		n.closeErr = n.storage.Close()
	})
	return n.closeErr
}

// ID returns this node's ID.
func (n *node[C, R]) ID() uint64 { return n.cfg.ID }
