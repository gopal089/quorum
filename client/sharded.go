package client

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"

	"github.com/gopal089/quorum/shard"
)

// Sharded talks to a sharded Quorum, in which several data groups each
// store some of the shards. It reads the configuration from the shard
// controller, sends each request to the group that owns the key's shard,
// and, if that group answers that it does not own it, reads the
// configuration again and retries.
//
// It has the same operations as a Client, and the same promises: a write is
// carried out at most once, and operations run one at a time. Its client ID
// and sequence numbers are the same for all groups. A group that refuses a
// request forgets it, so the request can be sent to another one unchanged.
//
// All requests go by the configuration in use (shard.InUse), which is not
// always the newest one.
type Sharded struct {
	opts Options
	id   uint64
	hc   *http.Client

	mu         sync.Mutex // serializes operations; guards the fields below
	seq        uint64
	controller *cluster
	config     shard.Config // number 0 until it has been read
	groups     map[shard.GroupID]*cluster
}

// NewSharded returns a client for the sharded Quorum whose shard controller
// is at opts.Servers.
func NewSharded(opts Options) (*Sharded, error) {
	opts, hc, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Sharded{opts: opts, id: opts.ClientID, hc: hc, controller: newCluster(hc, opts.AttemptTimeout, opts.Servers)}, nil
}

// ID returns the client's ID.
func (s *Sharded) ID() uint64 { return s.id }

// Put sets key to value.
func (s *Sharded) Put(ctx context.Context, key string, value []byte) error {
	_, err := s.do(ctx, http.MethodPut, key, value)
	return err
}

// Append adds value to the end of key's value, creating key if needed.
func (s *Sharded) Append(ctx context.Context, key string, value []byte) error {
	_, err := s.do(ctx, http.MethodPost, key, value)
	return err
}

// Delete removes key. Deleting a missing key is not an error.
func (s *Sharded) Delete(ctx context.Context, key string) error {
	_, err := s.do(ctx, http.MethodDelete, key, nil)
	return err
}

// Get returns key's value and whether the key exists. It sees every write
// that finished before Get started.
func (s *Sharded) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return getResult(s.do(ctx, http.MethodGet, key, nil))
}

// do runs one operation, retrying until it succeeds, fails for good, or the
// time runs out.
func (s *Sharded) do(ctx context.Context, method, key string, body []byte) (reply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	req := keyRequest(method, key, body, s.id, s.seq)
	ctx, cancel := context.WithTimeout(ctx, s.opts.Timeout)
	defer cancel()
	var wait backoff
	for {
		group, err := s.groupOf(ctx, key)
		if err != nil {
			return reply{}, fmt.Errorf("quorum: %s: find the group for shard %d: %w", req.what, shard.Of(key), err)
		}
		r, err := group.do(ctx, req)
		if err != nil {
			return reply{}, err
		}
		if !r.wrongGroup() {
			return r, keyError(method, r)
		}
		// The configuration this client has is not the one the group serves
		// by, or the group has not read it yet. Nothing was carried out.
		s.config = shard.Config{}
		if !wait.pause(ctx) {
			return reply{}, fmt.Errorf("quorum: %s: gave up: %w (last answer: %s)", req.what, ctx.Err(), r.message())
		}
	}
}

// groupOf returns the group that owns key's shard. If it does not have a
// configuration, it reads the one in use from the shard controller, waiting
// for the first groups to join if there are none yet.
func (s *Sharded) groupOf(ctx context.Context, key string) (*cluster, error) {
	var wait backoff
	for s.config.Num == 0 {
		cfg, err := s.askConfig(ctx, shard.InUse)
		switch {
		case err == nil:
			s.use(cfg)
		case !errors.Is(err, shard.ErrUnknownConfig):
			return nil, err
		case !wait.pause(ctx):
			return nil, fmt.Errorf("no group has joined yet: %w", ctx.Err())
		}
	}
	return s.groups[s.config.Shards[shard.Of(key)]], nil
}

// askConfig reads configuration num from the shard controller.
func (s *Sharded) askConfig(ctx context.Context, num uint64) (shard.Config, error) {
	res, err := askController(ctx, s.controller, shard.Command{Op: shard.OpQuery, Num: num, ClientID: s.id, Seq: max(s.seq, 1)})
	return res.Config, err
}

// use makes cfg the configuration that requests are sent by. Groups that
// have the same servers as before keep their known leader.
func (s *Sharded) use(cfg shard.Config) {
	groups := make(map[shard.GroupID]*cluster, len(cfg.Groups))
	for id, servers := range cfg.Groups {
		if g, ok := s.groups[id]; ok && slices.Equal(g.servers, servers) {
			groups[id] = g
		} else {
			groups[id] = newCluster(s.hc, s.opts.AttemptTimeout, servers)
		}
	}
	s.config, s.groups = cfg, groups
}

// ShardedStatus describes a whole sharded Quorum.
type ShardedStatus struct {
	// Newest is the newest configuration, and InUse the one that groups and
	// clients go by, with number 0 if there is none yet.
	Newest, InUse shard.Config
	// Controller is the status of each of the shard controller's nodes.
	Controller []NodeStatus
	// Groups is the status of the nodes of every group in InUse or Newest,
	// by group ID.
	Groups map[shard.GroupID][]NodeStatus
}

// Status asks the shard controller for its configurations, and every node
// for its status. Nodes that cannot be reached have Err set. The error says
// why the configurations could not be read; the status of the controller's
// nodes is there even then.
func (s *Sharded) Status(ctx context.Context) (ShardedStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := ShardedStatus{Controller: s.controller.status(ctx), Groups: make(map[shard.GroupID][]NodeStatus)}
	ctx, cancel := context.WithTimeout(ctx, s.opts.Timeout)
	defer cancel()
	var err error
	if st.Newest, err = s.askConfig(ctx, shard.Latest); err != nil {
		return st, err
	}
	if st.InUse, err = s.askConfig(ctx, shard.InUse); err != nil && !errors.Is(err, shard.ErrUnknownConfig) {
		return st, err
	}
	groups := make(map[shard.GroupID][]string)
	maps.Copy(groups, st.Newest.Groups)
	maps.Copy(groups, st.InUse.Groups) // if they differ about a group, this one counts
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, servers := range groups {
		wg.Go(func() {
			nodes := newCluster(s.hc, s.opts.AttemptTimeout, servers).status(ctx)
			mu.Lock()
			defer mu.Unlock()
			st.Groups[id] = nodes
		})
	}
	wg.Wait()
	return st, nil
}
