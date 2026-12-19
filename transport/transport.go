package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/gopal089/quorum/proto/raftpb"
	"github.com/gopal089/quorum/raft"
)

// Defaults for Config fields left zero.
const (
	DefaultSendTimeout   = time.Second
	DefaultQueueSize     = 4096
	DefaultMaxBatchBytes = 4 << 20 // 4 MiB
	DefaultMaxRetryDelay = 100 * time.Millisecond

	// maxMessageBytes bounds one gRPC message. A single Raft message can
	// carry several entries of up to about 1 MiB each.
	maxMessageBytes = 64 << 20
	// minRetryDelay is the first wait after a failed send to a peer.
	minRetryDelay = 10 * time.Millisecond
)

// Config configures a Transport.
type Config struct {
	// ID is this node's ID. Messages addressed to any other ID are refused.
	ID uint64
	// Peers maps every other node's ID to its gRPC address (host:port). An
	// entry for ID itself is ignored.
	Peers map[uint64]string
	// Listener is where this node accepts gRPC connections from its peers.
	// The transport serves on it and closes it on Close.
	Listener net.Listener
	// Deliver hands one received message to the local Raft node. It must
	// return promptly once ctx is done.
	Deliver func(ctx context.Context, m raft.Message) error
	// Logger receives connection warnings. Nil discards them.
	Logger *slog.Logger
	// SendTimeout bounds each attempt to send a batch to a peer.
	SendTimeout time.Duration
	// QueueSize is how many messages can wait for each peer. When a peer's
	// queue is full, new messages to it are dropped.
	QueueSize int
	// MaxBatchBytes is roughly how many bytes of messages one gRPC call to a
	// peer carries.
	MaxBatchBytes int
	// MaxRetryDelay caps how long the transport waits before trying an
	// unreachable peer again, and how long gRPC waits between reconnects.
	// Keep it below the Raft election timeout: a node that comes back must
	// hear from the leader before its election timer fires, or it starts
	// an election it cannot win and makes the real leader step down.
	MaxRetryDelay time.Duration

	// SnapshotChunkBytes is how much snapshot data one chunk of an
	// InstallSnapshot stream carries.
	SnapshotChunkBytes int
	// SnapshotTimeout bounds sending one whole snapshot.
	SnapshotTimeout time.Duration
	// MaxSnapshotBytes is the largest snapshot this node accepts.
	MaxSnapshotBytes int
}

// Transport carries Raft messages between nodes over gRPC.
//
// Raft can tolerate lost, delayed, duplicated and reordered messages, so
// the transport makes no delivery promises. That freedom keeps it simple
// and keeps one slow or dead node from hurting the others:
//
//   - Send never blocks. Each peer has its own queue and its own sending
//     goroutine; a full queue drops new messages.
//   - Every gRPC call has a timeout. After a failure the peer's queued
//     messages are thrown away (they are stale; Raft resends what still
//     matters with its next heartbeat) and the next attempt waits a little,
//     backing off from 10 ms up to MaxRetryDelay while the peer stays
//     unreachable.
//   - gRPC reconnects on its own once the peer is back.
//   - Snapshots (InstallSnapshot messages) go through a call of their own,
//     in chunks, so a big one neither hits gRPC's message size limit nor
//     holds up the heartbeats behind it.
type Transport struct {
	id          uint64
	log         *slog.Logger
	deliver     func(context.Context, raft.Message) error
	server      *grpc.Server
	peers       map[uint64]*peer
	maxSnapshot int

	ctx       context.Context // canceled by Close; bounds in-flight sends
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// PeerStats counts what happened to the messages sent to one peer.
type PeerStats struct {
	Addr      string
	Sent      uint64 // delivered to the peer
	Failed    uint64 // lost because a send to the peer failed
	Dropped   uint64 // never sent: the queue was full or held stale messages after a failure
	Reachable bool   // whether the last send succeeded
	Snapshots uint64 // snapshots delivered to the peer (also counted in Sent)
}

// New starts a transport: a gRPC server on cfg.Listener and one sending
// goroutine per peer. Connections to peers are made lazily, so peers do not
// need to be running yet.
func New(cfg Config) (*Transport, error) {
	if cfg.Listener == nil || cfg.Deliver == nil {
		return nil, errors.New("transport: Config.Listener and Config.Deliver are required")
	}
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = DefaultSendTimeout
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = DefaultQueueSize
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if cfg.MaxRetryDelay <= 0 {
		cfg.MaxRetryDelay = DefaultMaxRetryDelay
	}
	if cfg.SnapshotChunkBytes <= 0 {
		cfg.SnapshotChunkBytes = DefaultSnapshotChunkBytes
	}
	if cfg.SnapshotTimeout <= 0 {
		cfg.SnapshotTimeout = DefaultSnapshotTimeout
	}
	if cfg.MaxSnapshotBytes <= 0 {
		cfg.MaxSnapshotBytes = DefaultMaxSnapshotBytes
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{
		id:          cfg.ID,
		log:         log,
		deliver:     cfg.Deliver,
		peers:       make(map[uint64]*peer),
		maxSnapshot: cfg.MaxSnapshotBytes,
		ctx:         ctx,
		cancel:      cancel,
	}
	for id, addr := range cfg.Peers {
		if id == cfg.ID {
			continue
		}
		// "passthrough" hands the address to the dialer as is, so every
		// connection attempt looks the host name up again. gRPC's default
		// DNS resolver instead waits about a second after a failed lookup
		// and re-resolves at most every 30 seconds. In Docker that meant a
		// node whose name did not exist yet at the first try (or that came
		// back with a new IP) stayed unreachable long enough to start
		// needless elections.
		conn, err := grpc.NewClient("passthrough:///"+addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessageBytes)),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff: backoff.Config{BaseDelay: min(20*time.Millisecond, cfg.MaxRetryDelay), Multiplier: 1.6, Jitter: 0.2,
					MaxDelay: cfg.MaxRetryDelay},
				MinConnectTimeout: cfg.SendTimeout,
			}))
		if err != nil {
			t.closePeers()
			cancel()
			return nil, fmt.Errorf("transport: peer n%d at %q: %w", id, addr, err)
		}
		p := &peer{
			id: id, addr: addr, conn: conn, client: raftpb.NewRaftClient(conn),
			queue:   make(chan raft.Message, cfg.QueueSize),
			snapc:   make(chan raft.Message, 1),
			timeout: cfg.SendTimeout, maxBatch: cfg.MaxBatchBytes, maxDelay: cfg.MaxRetryDelay,
			chunkBytes: cfg.SnapshotChunkBytes, snapTimeout: cfg.SnapshotTimeout,
			log: log.With("peer", fmt.Sprintf("n%d", id), "addr", addr),
		}
		p.reachable.Store(true)
		t.peers[id] = p
	}

	t.server = grpc.NewServer(grpc.MaxRecvMsgSize(maxMessageBytes))
	raftpb.RegisterRaftServer(t.server, &raftService{t: t})
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		if err := t.server.Serve(cfg.Listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.log.Error("raft gRPC server stopped", "err", err)
		}
	}()
	for _, p := range t.peers {
		t.wg.Add(2)
		go func() {
			defer t.wg.Done()
			p.run(t.ctx)
		}()
		go func() {
			defer t.wg.Done()
			p.runSnapshots(t.ctx)
		}()
	}
	return t, nil
}

// Send queues messages for their receivers and returns at once. Messages to
// unknown nodes, and messages that do not fit in a peer's queue, are
// dropped; Raft retries what matters.
func (t *Transport) Send(msgs []raft.Message) {
	for _, m := range msgs {
		p, ok := t.peers[m.To]
		switch {
		case !ok:
		case m.Type == raft.MsgSnap:
			p.enqueueSnapshot(m)
		default:
			p.enqueue(m)
		}
	}
}

// Stats returns per-peer counters.
func (t *Transport) Stats() map[uint64]PeerStats {
	out := make(map[uint64]PeerStats, len(t.peers))
	for id, p := range t.peers {
		out[id] = PeerStats{
			Addr: p.addr, Sent: p.sent.Load(), Failed: p.failed.Load(),
			Dropped: p.dropped.Load(), Reachable: p.reachable.Load(),
			Snapshots: p.snapshots.Load(),
		}
	}
	return out
}

// Close stops sending and receiving and waits for the transport's
// goroutines to finish. It is safe to call more than once.
func (t *Transport) Close() error {
	t.closeOnce.Do(func() {
		t.cancel()
		t.server.Stop() // also closes the listener
		t.wg.Wait()
		t.closePeers()
	})
	return nil
}

func (t *Transport) closePeers() {
	for _, p := range t.peers {
		p.conn.Close()
	}
}

// raftService receives batches from peers.
type raftService struct {
	raftpb.UnimplementedRaftServer
	t *Transport
}

func (s *raftService) Send(ctx context.Context, b *raftpb.Batch) (*raftpb.Ack, error) {
	for _, pm := range b.GetMessages() {
		m, err := fromPB(pm)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if m.To != s.t.id {
			return nil, status.Errorf(codes.InvalidArgument, "message for n%d sent to n%d", m.To, s.t.id)
		}
		if err := s.t.deliver(ctx, m); err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
	}
	return &raftpb.Ack{}, nil
}

// peer sends queued messages to one other node.
type peer struct {
	id       uint64
	addr     string
	conn     *grpc.ClientConn
	client   raftpb.RaftClient
	queue    chan raft.Message
	timeout  time.Duration
	maxBatch int
	maxDelay time.Duration
	log      *slog.Logger

	snapc       chan raft.Message // InstallSnapshot messages, sent by runSnapshots
	chunkBytes  int
	snapTimeout time.Duration

	sent, failed, dropped, snapshots atomic.Uint64
	reachable                        atomic.Bool
}

func (p *peer) enqueue(m raft.Message) {
	select {
	case p.queue <- m:
	default:
		p.dropped.Add(1)
	}
}

// run sends batches until ctx is canceled.
func (p *peer) run(ctx context.Context) {
	var delay time.Duration
	for {
		var first raft.Message
		select {
		case first = <-p.queue:
		case <-ctx.Done():
			return
		}
		batch := p.collect(first)

		callCtx, cancel := context.WithTimeout(ctx, p.timeout)
		_, err := p.client.Send(callCtx, &raftpb.Batch{Messages: batch})
		cancel()
		if err == nil {
			p.sent.Add(uint64(len(batch)))
			if !p.reachable.Swap(true) {
				p.log.Info("peer reachable again")
			}
			delay = 0
			continue
		}
		if ctx.Err() != nil {
			return
		}

		p.failed.Add(uint64(len(batch)))
		if p.reachable.Swap(false) {
			p.log.Warn("cannot reach peer; will keep retrying", "err", err)
		}
		// Whatever queued up during the failed call is stale by now.
		p.drop()
		delay = min(max(2*delay, minRetryDelay), p.maxDelay)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
	}
}

// collect builds a batch starting with first, adding queued messages until
// the batch is about maxBatch bytes or the queue is empty.
func (p *peer) collect(first raft.Message) []*raftpb.Message {
	pm := toPB(first)
	batch, size := []*raftpb.Message{pm}, proto.Size(pm)
	for size < p.maxBatch {
		select {
		case m := <-p.queue:
			pm := toPB(m)
			batch = append(batch, pm)
			size += proto.Size(pm)
		default:
			return batch
		}
	}
	return batch
}

// drop empties the queue.
func (p *peer) drop() {
	for {
		select {
		case <-p.queue:
			p.dropped.Add(1)
		default:
			return
		}
	}
}
