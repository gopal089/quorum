package server

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/storage"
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
	*node[kv.Command, kv.Result]
	kv *kv.Store
}

// Open starts a node: it opens the data directory, rebuilds the Raft node
// from what was saved there, connects to the other nodes and starts the
// node's loop. The key-value store, exactly-once session table included,
// is rebuilt from the latest snapshot plus the committed entries after it.
func Open(cfg Config) (*Server, error) {
	s := &Server{}
	n, err := newNode(cfg, func(rc replica.Config) (*replica.Machine[kv.Command, kv.Result], error) {
		rep, err := replica.New(rc)
		if err != nil {
			return nil, err
		}
		s.kv = rep.Store()
		return rep.Machine, nil
	})
	if err != nil {
		return nil, err
	}
	s.node = n
	n.start()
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
	latency := &s.metrics.proposals
	if cmd.Op == kv.OpGet {
		latency = &s.metrics.reads
	}
	return s.do(ctx, cmd, latency)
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
