package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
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

// DefaultPollInterval is the default for GroupConfig.PollInterval.
const DefaultPollInterval = 100 * time.Millisecond

// GroupConfig configures one node of a data group.
type GroupConfig struct {
	Config
	// Group is the group's ID, the one it has in the shard controller. All
	// nodes of a group must have the same one.
	Group shard.GroupID
	// Controllers are the base URLs of the shard controller's nodes.
	Controllers []string
	// PollInterval is how often a group without a configuration asks the
	// shard controller for one. Zero means DefaultPollInterval.
	PollInterval time.Duration
}

// Group is one node of a data group, the Raft cluster that stores some of
// the shards of a sharded Quorum. It has the same API for keys as a Server,
// but answers "wrong group" for a key in a shard that its group does not
// own.
//
// While the group has no configuration, its leader asks the shard
// controller for the one in use, and puts it into the group's log. From
// then on the group stays on it (see shard.InUse) and does not need the
// shard controller any more.
type Group struct {
	*node[group.Command, kv.Result]
	id   shard.GroupID
	poll time.Duration

	store   *kv.Store
	serving atomic.Pointer[serving]
	refused atomic.Uint64 // requests answered with "wrong group"

	controller *client.Controller
	stopPoll   context.CancelFunc
	pollDone   chan struct{}
}

// serving says what a group serves. The replicated state that decides it
// belongs to the node's loop, which publishes this for everybody else.
type serving struct {
	config uint64 // the configuration's number, 0 if there is none yet
	shards int    // how many shards the group owns in it
}

// OpenGroup starts a node of a data group.
func OpenGroup(cfg GroupConfig) (*Group, error) {
	if cfg.Group == shard.NoGroup {
		return nil, errors.New("server: GroupConfig.Group is required, and cannot be 0")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	controller, err := client.NewController(client.Options{Servers: cfg.Controllers, Timeout: DefaultRequestTimeout, AttemptTimeout: DefaultRequestTimeout / 2})
	if err != nil {
		return nil, fmt.Errorf("server: the shard controller of a data group: %w", err)
	}
	if cfg.Logger != nil {
		cfg.Logger = cfg.Logger.With("group", uint64(cfg.Group))
	}
	state := group.NewState()
	n, err := newNode(cfg.Config, func(rc replica.Config) (*replica.Machine[group.Command, kv.Result], error) {
		return replica.NewMachine(rc, state)
	})
	if err != nil {
		return nil, err
	}
	g := &Group{node: n, id: cfg.Group, poll: cfg.PollInterval, store: state.Store(), controller: controller, pollDone: make(chan struct{})}
	g.serving.Store(&serving{})
	n.changed = func() error { return g.publish(state) }
	n.ownMetrics = func(w io.Writer) {
		s := g.serving.Load()
		writeGauge(w, "quorum_config_number", "Number of the configuration this group serves by, 0 if it has none yet.", float64(s.config))
		writeGauge(w, "quorum_shards", "Shards this group owns.", float64(s.shards))
		writeCounter(w, "quorum_wrong_group_total", "Requests this node refused because another group owns the key's shard.", g.refused.Load())
	}
	if err := g.publish(state); err != nil {
		n.abandon()
		return nil, err
	}
	var ctx context.Context
	ctx, g.stopPoll = context.WithCancel(context.Background())
	n.start()
	go g.adoptConfig(ctx)
	return g, nil
}

// publish says what the group serves, if that has changed. It returns an
// error, which stops the node, if the group's log says that this is another
// group: some nodes were started with the wrong ID, and must not go on
// serving.
func (g *Group) publish(state *group.State) error {
	if state.ConfigNum() == g.serving.Load().config {
		return nil
	}
	if id := state.ID(); id != g.id {
		return fmt.Errorf("server: this node was started as part of group %d, but its cluster is group %d", g.id, id)
	}
	cfg := state.Config()
	now := &serving{config: cfg.Num, shards: cfg.Owned()[g.id]}
	g.serving.Store(now)
	g.log.Info("serving by a configuration of the shard controller", "number", now.config, "shards", now.shards)
	return nil
}

// adoptConfig gets the group its configuration: it asks the shard
// controller, as long as this node leads the group and the group has none,
// and proposes what it gets to the group.
func (g *Group) adoptConfig(ctx context.Context) {
	defer close(g.pollDone)
	for quiet := false; g.serving.Load().config == 0; {
		if g.status.Load().Role == raft.Leader {
			cfg, err := g.controller.Query(ctx, shard.InUse)
			if err == nil {
				_, err = g.do(ctx, group.Command{Adopt: &group.Adoption{Group: g.id, Config: cfg}}, new(histogram))
			}
			if err != nil && ctx.Err() == nil && !quiet {
				quiet = true // said once is enough: it goes on until there is a configuration
				g.log.Info("no configuration yet, so this group serves nothing; asking the shard controller until there is one", "err", err)
			}
		}
		select {
		case <-time.After(g.poll):
		case <-ctx.Done():
			return
		case <-g.done:
			return
		}
	}
}

// Close stops the node; see Server.Close.
func (g *Group) Close() error {
	g.stopPoll()
	<-g.pollDone
	return g.node.Close()
}

// Do runs one key-value command through Raft, as Server.Do does. If the
// group does not own the key's shard, the error is a
// *group.WrongGroupError, and nothing was carried out.
func (g *Group) Do(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	if err := cmd.Validate(); err != nil {
		return kv.Result{}, err
	}
	latency := &g.metrics.proposals
	if cmd.Op == kv.OpGet {
		latency = &g.metrics.reads
	}
	return g.do(ctx, group.Command{KV: cmd}, latency)
}

// Status returns this node's current status.
func (g *Group) Status() NodeStatus {
	ns, s := g.nodeStatus(), g.serving.Load()
	ns.Group, ns.Config, ns.Shards = uint64(g.id), s.config, s.shards
	ns.Keys, ns.Sessions = g.store.Len(), g.store.Sessions()
	ns.StateHash = fmt.Sprintf("%016x", g.store.Hash())
	return ns
}

// Handler returns the client API, which is that of Server.Handler plus one
// answer: 421 with a Quorum-Wrong-Group header, for a key in a shard that
// the group does not own. The header's value is the number of the
// configuration that the group serves by, 0 if it has none yet. The request
// was not carried out, and the client can send it to the right group with
// the same Quorum-Client-Id and Quorum-Seq.
func (g *Group) Handler() http.Handler {
	mux := http.NewServeMux()
	keyAPI{do: g.Do, timeout: g.cfg.RequestTimeout, fail: g.fail}.register(mux)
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
