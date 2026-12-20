package server

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/storage"
	"github.com/gopal089/quorum/transport"
)

// WALFileName is the name of the Raft write-ahead log inside the data
// directory.
const WALFileName = "raft.wal"

// legacyWALFileName is the log of the pre-Raft single-server version. Its
// format is different, so it is left alone.
const legacyWALFileName = "quorum.wal"

// Defaults for Config fields left zero.
const (
	DefaultTickInterval     = 10 * time.Millisecond
	DefaultElectionTick     = 15 // 150-300 ms election timeouts with 10 ms ticks
	DefaultHeartbeatTick    = 3  // a heartbeat every 30 ms
	DefaultMaxEntriesPerMsg = 16
	DefaultRequestTimeout   = 2 * time.Second
	DefaultSnapshotEvery    = 1000
)

var (
	// ErrClosed is returned for requests after Close.
	ErrClosed = errors.New("server: closed")

	// ErrProposalDropped means the node stopped being the leader before the
	// request's log entry was committed. The entry may still be committed
	// by the next leader, or it may be overwritten; retrying with the same
	// client ID and sequence number is safe either way.
	ErrProposalDropped = replica.ErrProposalDropped
)

// NotLeaderError is returned for a request sent to a node that is not the
// leader. Requests must go to the leader, because only the leader can add
// entries to the log.
type NotLeaderError struct {
	Leader    uint64 // the current leader, or 0 if unknown (an election is under way)
	LeaderURL string // the leader's client URL, if known
}

func (e *NotLeaderError) Error() string {
	switch {
	case e.Leader == 0:
		return "server: no leader is known right now; retry shortly"
	case e.LeaderURL == "":
		return fmt.Sprintf("server: not the leader; the leader is n%d", e.Leader)
	default:
		return fmt.Sprintf("server: not the leader; the leader is n%d at %s", e.Leader, e.LeaderURL)
	}
}

// Config configures one node.
type Config struct {
	// ID is this node's ID, from 1 up. Zero means 1.
	ID uint64
	// DataDir holds the node's Raft write-ahead log. Created if missing.
	DataDir string
	// Peers maps every node's ID, including this one, to its Raft (gRPC)
	// address. Empty means a cluster of just this node.
	Peers map[uint64]string
	// ClientURLs maps node IDs to the base URL clients use to reach them,
	// such as http://127.0.0.1:8081. A follower uses it to redirect clients
	// to the leader. Optional.
	ClientURLs map[uint64]string
	// RaftListener accepts gRPC connections from the other nodes. Required
	// when there are other nodes; closed by Close.
	RaftListener net.Listener

	// TickInterval is how much real time one Raft tick lasts.
	TickInterval time.Duration
	// ElectionTick and HeartbeatTick are the Raft timeouts, in ticks.
	ElectionTick  int
	HeartbeatTick int
	// MaxEntriesPerMsg caps the entries in one AppendEntries.
	MaxEntriesPerMsg int
	// RequestTimeout is how long an HTTP request waits for its entry to be
	// committed and applied.
	RequestTimeout time.Duration
	// SnapshotEvery is how many applied entries trigger a snapshot, after
	// which the log entries it covers are discarded. Zero means
	// DefaultSnapshotEvery.
	SnapshotEvery uint64
	// SnapshotKeep is how many entries before a snapshot stay in memory,
	// so a follower a little behind catches up from the log rather than
	// needing the whole snapshot. Zero means SnapshotEvery.
	SnapshotKeep uint64
	// LogReads sends GETs through the Raft log like writes, instead of
	// answering them with ReadIndex. For comparing the two.
	LogReads bool
	// DisablePreVote and DisableCheckQuorum turn off those Raft features,
	// which are on by default (see raft.Config).
	DisablePreVote     bool
	DisableCheckQuorum bool

	// Logger receives the node's logs. Nil discards them.
	Logger *slog.Logger

	// Test hooks: wrap the persister and sender the loop uses.
	wrapPersister func(persister) persister
	wrapSender    func(sender) sender
	bugs          bugs.Set // planted bugs, for tests that check they are caught
}

// Server is one Quorum node: a Raft node with its storage, its transport to
// the other nodes, and the key-value store it applies committed commands
// to. Every client request becomes a log entry; the request is answered
// once that entry is committed and applied.
type Server struct {
	cfg       Config
	log       *slog.Logger
	storage   *storage.RaftStorage
	transport *transport.Transport // nil when the cluster is just this node
	kv        *kv.Store

	// The loop goroutine owns rep, waiting, nextTicket and lastLeadership.
	// Everyone else talks to it through these channels.
	rep       *replica.Replica
	persister persister
	sender    sender
	propc     chan *proposal
	recvc     chan raft.Message
	stopc     chan struct{}
	done      chan struct{}
	err       error // why the loop stopped, if it failed; read after done is closed

	waiting        map[replica.Ticket]*proposal // requests submitted to rep, not yet answered
	nextTicket     replica.Ticket
	lastLeadership leadership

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
type proposal struct {
	cmd  kv.Command
	done chan proposalResult
}

type proposalResult struct {
	res kv.Result
	err error
}

// Open starts a node: it opens the data directory, rebuilds the Raft node
// from what was saved there, connects to the other nodes and starts the
// node's loop. The key-value store, exactly-once session table included,
// is rebuilt from the latest snapshot plus the committed entries after it.
func Open(cfg Config) (*Server, error) {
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
	rep, err := replica.New(replica.Config{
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

	s := &Server{
		cfg:       cfg,
		log:       log,
		storage:   store,
		kv:        rep.Store(),
		rep:       rep,
		persister: store,
		sender:    noSender{},
		propc:     make(chan *proposal, 64),
		recvc:     make(chan raft.Message, 1024),
		stopc:     make(chan struct{}),
		done:      make(chan struct{}),
		waiting:   make(map[replica.Ticket]*proposal),
	}
	if len(cfg.Peers) > 1 {
		t, err := transport.New(transport.Config{
			ID: cfg.ID, Peers: cfg.Peers, Listener: cfg.RaftListener,
			Deliver: s.deliver, Logger: log,
			// Retry a restarted peer well within the shortest election
			// timeout, so it hears from the leader before it starts a
			// needless election.
			MaxRetryDelay: cfg.TickInterval * time.Duration(cfg.ElectionTick) / 2,
		})
		if err != nil {
			store.Close()
			return nil, fmt.Errorf("server: %w", err)
		}
		s.transport, s.sender = t, t
	}
	if cfg.wrapPersister != nil {
		s.persister = cfg.wrapPersister(s.persister)
	}
	if cfg.wrapSender != nil {
		s.sender = cfg.wrapSender(s.sender)
	}
	st := rep.Status()
	s.status.Store(&st)
	s.metrics.walBytes.Store(store.WALSize())
	s.lastLeadership = leadership{st.Role, st.Term, st.Lead}
	log.Info("raft node started", "term", st.Term, "vote", st.Vote, "snapshot", snap.Index,
		"log_entries", len(entries), "commit", st.Commit, "cluster_size", len(cfg.Peers))

	go s.run()
	return s, nil
}

func (c Config) withDefaults() (Config, error) {
	if c.ID == 0 {
		c.ID = 1
	}
	if c.DataDir == "" {
		return c, errors.New("server: Config.DataDir is required")
	}
	if len(c.Peers) == 0 {
		c.Peers = map[uint64]string{c.ID: ""}
	}
	if _, ok := c.Peers[c.ID]; !ok {
		return c, fmt.Errorf("server: Config.Peers does not include this node (n%d)", c.ID)
	}
	if len(c.Peers) > 1 && c.RaftListener == nil {
		return c, errors.New("server: Config.RaftListener is required in a cluster of more than one node")
	}
	if c.TickInterval <= 0 {
		c.TickInterval = DefaultTickInterval
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = DefaultElectionTick
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = DefaultHeartbeatTick
	}
	if c.MaxEntriesPerMsg == 0 {
		c.MaxEntriesPerMsg = DefaultMaxEntriesPerMsg
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	if c.SnapshotEvery == 0 {
		c.SnapshotEvery = DefaultSnapshotEvery
	}
	if c.SnapshotKeep == 0 {
		c.SnapshotKeep = c.SnapshotEvery
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return c, nil
}

// ID returns this node's ID.
func (s *Server) ID() uint64 { return s.cfg.ID }

// Do runs one key-value command through Raft: the leader adds it to the
// log, and Do returns its result once the entry is committed and applied.
// On a node that is not the leader it returns a *NotLeaderError at once.
//
// If ctx ends first, the command may or may not have been applied. Callers
// that set a client ID and sequence number can simply retry: a duplicate
// returns the saved result instead of running again.
func (s *Server) Do(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	if err := cmd.Validate(); err != nil {
		return kv.Result{}, err
	}
	start := time.Now()
	p := &proposal{cmd: cmd, done: make(chan proposalResult, 1)}
	select {
	case s.propc <- p:
	case <-ctx.Done():
		return kv.Result{}, fmt.Errorf("server: %w", ctx.Err())
	case <-s.done:
		return kv.Result{}, s.stoppedErr()
	}
	select {
	case r := <-p.done:
		if r.err == nil {
			if cmd.Op == kv.OpGet {
				s.metrics.reads.observe(time.Since(start))
			} else {
				s.metrics.proposals.observe(time.Since(start))
			}
		}
		return r.res, r.err
	case <-ctx.Done():
		return kv.Result{}, fmt.Errorf("server: waiting for the request to commit: %w", ctx.Err())
	case <-s.done:
		return kv.Result{}, s.stoppedErr()
	}
}

// deliver hands a message from another node to the loop. The transport
// calls it.
func (s *Server) deliver(ctx context.Context, m raft.Message) error {
	select {
	case s.recvc <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return s.stoppedErr()
	}
}

// Done is closed when the node's loop stops, either because of Close or
// because of a failure that makes it unsafe to go on (such as a failed
// fsync). Err says which.
func (s *Server) Done() <-chan struct{} { return s.done }

// Err returns why the loop stopped, or nil if it is running or was closed
// normally.
func (s *Server) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

func (s *Server) stoppedErr() error {
	if s.err != nil {
		return fmt.Errorf("server: node stopped: %w", s.err)
	}
	return ErrClosed
}

// Close stops the node: the loop first (so nothing new is saved or sent),
// then the transport, then the storage. Calling it again returns the first
// result.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		close(s.stopc)
		<-s.done
		if s.transport != nil {
			s.transport.Close()
		}
		s.closeErr = s.storage.Close()
	})
	return s.closeErr
}

// ensureDir creates dir if it does not exist and makes its directory entry
// durable by fsyncing the parent.
func ensureDir(dir string) error {
	_, err := os.Stat(dir)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("server: data dir: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("server: create data dir: %w", err)
	}
	if err := storage.SyncDir(filepath.Dir(filepath.Clean(dir))); err != nil {
		return fmt.Errorf("server: create data dir: %w", err)
	}
	return nil
}
