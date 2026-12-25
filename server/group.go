package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

// Defaults for GroupConfig fields left zero.
const (
	DefaultPollInterval = 100 * time.Millisecond
	DefaultPieceSize    = 256 << 10 // 256 KiB
)

// GroupConfig configures one node of a data group.
type GroupConfig struct {
	Config
	// Group is the group's ID, the one it has in the shard controller. All
	// nodes of a group must have the same one.
	Group shard.GroupID
	// Controllers are the base URLs of the shard controller's nodes.
	Controllers []string
	// PollInterval is how often the group asks the shard controller for the
	// next configuration, and how often it tries again to hand over a shard
	// to a group that was not ready. Zero means DefaultPollInterval.
	PollInterval time.Duration
	// PieceSize is how many bytes of a shard are sent to another group at a
	// time, at most group.MaxPieceSize. Zero means DefaultPieceSize.
	PieceSize int
}

// Group is one node of a data group, the Raft cluster that stores some of
// the shards of a sharded Quorum. It has the same API for keys as a Server,
// but answers "wrong group" for a key in a shard that its group does not
// serve.
//
// The group's leader follows the configurations of the shard controller.
// When a configuration gives one of the group's shards to another group, the
// leader hands it over; see leadGroup.
type Group struct {
	*node[group.Command, group.Result]
	id        shard.GroupID
	poll      time.Duration
	pieceSize int

	// view describes the replicated state, which belongs to the node's loop.
	// The loop publishes a new view whenever the version of the state changes,
	// and then sends to viewed.
	view    atomic.Pointer[group.View]
	viewed  chan struct{}
	version uint64        // of the state when it was last published; for the loop only
	refused atomic.Uint64 // requests answered with "wrong group"

	controller *client.Controller
	stopLead   context.CancelFunc
	leadDone   chan struct{}
}

// OpenGroup starts a node of a data group.
func OpenGroup(cfg GroupConfig) (*Group, error) {
	if cfg.Group == shard.NoGroup {
		return nil, errors.New("server: GroupConfig.Group is required, and cannot be 0")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.PieceSize <= 0 {
		cfg.PieceSize = DefaultPieceSize
	}
	if cfg.PieceSize > group.MaxPieceSize {
		return nil, fmt.Errorf("server: GroupConfig.PieceSize is %d, but at most %d is possible", cfg.PieceSize, group.MaxPieceSize)
	}
	controller, err := client.NewController(client.Options{Servers: cfg.Controllers, Timeout: DefaultRequestTimeout, AttemptTimeout: DefaultRequestTimeout / 2})
	if err != nil {
		return nil, fmt.Errorf("server: the shard controller of a data group: %w", err)
	}
	if cfg.Logger != nil {
		cfg.Logger = cfg.Logger.With("group", uint64(cfg.Group))
	}
	state := group.NewState()
	n, err := newNode(cfg.Config, func(rc replica.Config) (*replica.Machine[group.Command, group.Result], error) {
		return replica.NewMachine(rc, state)
	})
	if err != nil {
		return nil, err
	}
	g := &Group{node: n, id: cfg.Group, poll: cfg.PollInterval, pieceSize: cfg.PieceSize, viewed: make(chan struct{}, 1),
		controller: controller, leadDone: make(chan struct{})}
	n.changed = func() error { return g.publish(state) }
	n.ownMetrics = func(w io.Writer) {
		v := g.view.Load()
		writeGauge(w, "quorum_config_number", "Number of the configuration this group is at, 0 if it has none yet.", float64(v.Config.Num))
		writeGauge(w, "quorum_shards", "Shards this group serves.", float64(v.Serving))
		writeGauge(w, "quorum_shards_arriving", "Shards this group waits for, because its configuration gives them to it.", float64(len(v.Arrivals)))
		writeGauge(w, "quorum_shards_leaving", "Shards this group still has to hand over to other groups.", float64(len(v.Moves)))
		writeCounter(w, "quorum_wrong_group_total", "Requests this node refused because the group does not serve the key's shard.", g.refused.Load())
	}
	if err := g.publish(state); err != nil {
		n.abandon()
		return nil, err
	}
	var ctx context.Context
	ctx, g.stopLead = context.WithCancel(context.Background())
	n.start()
	go g.leadGroup(ctx)
	return g, nil
}

// publish publishes a new view, if the state has changed. It returns an
// error, which stops the node, if the group's log says that this is another
// group: some nodes were started with the wrong ID, and must not go on
// serving.
func (g *Group) publish(state *group.State) error {
	old := g.view.Load()
	if old != nil && state.Version() == g.version {
		return nil
	}
	if id := state.ID(); id != shard.NoGroup && id != g.id {
		return fmt.Errorf("server: this node was started as part of group %d, but its cluster is group %d", g.id, id)
	}
	v := state.View()
	g.version = state.Version()
	g.view.Store(&v)
	select {
	case g.viewed <- struct{}{}:
	default: // the last signal has not been taken yet, and will do for this one, too
	}
	switch {
	case old == nil:
	case old.Config.Num != v.Config.Num:
		g.log.Info("went to a configuration of the shard controller", "number", v.Config.Num,
			"serves", v.Serving, "waits_for", len(v.Arrivals), "hands_over", len(v.Moves))
	case !old.Settled() && v.Settled():
		g.log.Info("all shards have moved", "configuration", v.Config.Num, "serves", v.Serving)
	}
	return nil
}

// Close stops the node; see Server.Close.
func (g *Group) Close() error {
	g.stopLead()
	<-g.leadDone
	return g.node.Close()
}

// Do runs one key-value command through Raft, as Server.Do does. If the
// group does not serve the key's shard, the error is a
// *group.WrongGroupError, and nothing was carried out.
func (g *Group) Do(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	if err := cmd.Validate(); err != nil {
		return kv.Result{}, err
	}
	latency := &g.metrics.proposals
	if cmd.Op == kv.OpGet {
		latency = &g.metrics.reads
	}
	res, err := g.do(ctx, group.Command{KV: cmd}, latency)
	return res.KV, err
}

// Status returns this node's current status.
func (g *Group) Status() NodeStatus {
	ns, v := g.nodeStatus(), g.view.Load()
	ns.Group, ns.Config = uint64(g.id), v.Config.Num
	ns.Shards, ns.Arriving, ns.Leaving = v.Serving, len(v.Arrivals), len(v.Moves)
	for _, a := range v.Arrivals {
		ns.ArrivedBytes += a.Received
	}
	ns.Keys, ns.Sessions = v.Keys(), v.Sessions()
	ns.StateHash = fmt.Sprintf("%016x", v.Hash())
	return ns
}

// Handler returns the client API, which is that of Server.Handler plus one
// answer: 421 with a Quorum-Wrong-Group header, for a key in a shard that
// the group does not serve. The header's value is the number of the
// configuration to go by for this shard, 0 if the group does not know any.
// The request was not carried out, and the client can send it to the group
// that owns the shard there, with the same Quorum-Client-Id and Quorum-Seq.
//
// There is one more request, which other groups send to hand over a shard:
//
//	PUT /shards/{shard}?config=&from=&to=&sum=&total=&offset=
//
// The body is a piece of the shard, and the other values are those of
// group.Piece. The answer is a group.Receipt, as JSON, or 409 if the shard
// is not for this group.
func (g *Group) Handler() http.Handler {
	mux := http.NewServeMux()
	keyAPI{do: g.Do, timeout: g.cfg.RequestTimeout, fail: g.fail}.register(mux)
	mux.HandleFunc("PUT /shards/{shard}", g.handlePiece)
	g.registerNodeAPI(mux, g.Status)
	return mux
}

func (g *Group) fail(w http.ResponseWriter, r *http.Request, err error) {
	var wrong *group.WrongGroupError
	if errors.As(err, &wrong) {
		g.refused.Add(1)
		w.Header().Set(HeaderWrongGroup, strconv.FormatUint(wrong.Config, 10))
		http.Error(w, wrong.Error(), http.StatusMisdirectedRequest)
		return
	}
	g.writeError(w, r, err, keyErrorStatus(err))
}

// handlePiece takes a piece of a shard from another group.
func (g *Group) handlePiece(w http.ResponseWriter, r *http.Request) {
	p, err := parsePiece(r.PathValue("shard"), r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if p.Data, err = io.ReadAll(http.MaxBytesReader(w, r.Body, group.MaxPieceSize)); err != nil {
		http.Error(w, "reading the piece: "+err.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.RequestTimeout)
	defer cancel()
	res, err := g.do(ctx, group.Command{Piece: &p}, new(histogram))
	switch {
	case errors.Is(err, group.ErrNotForUs):
		g.log.Error("another group tried to hand over a shard that is not for this group: are the servers in the shard controller's configuration right?", "err", err)
		http.Error(w, err.Error(), http.StatusConflict)
	case errors.Is(err, group.ErrInvalidCommand):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case err != nil:
		g.writeError(w, r, err, 0)
	default:
		writeJSON(w, res.Receipt)
	}
}

// parsePiece returns the piece that the path and query of a request
// describe, without its data.
func parsePiece(number string, q url.Values) (group.Piece, error) {
	var p group.Piece
	i, err := strconv.Atoi(number)
	if err != nil {
		return p, fmt.Errorf("the shard must be a number, not %q", number)
	}
	p.Shard = i
	for name, field := range map[string]*uint64{"config": &p.Config, "from": (*uint64)(&p.From), "to": (*uint64)(&p.To),
		"sum": &p.Sum, "total": &p.Total, "offset": &p.Offset} {
		if *field, err = strconv.ParseUint(q.Get(name), 10, 64); err != nil {
			return p, fmt.Errorf("%s must be a number, not %q", name, q.Get(name))
		}
	}
	return p, nil
}

// leads reports whether this node is the leader of the group.
func (g *Group) leads() bool { return g.status.Load().Role == raft.Leader }
