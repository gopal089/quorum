package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gopal089/quorum/shard"
)

// groupPatience is how long a Sharded waits for a data group, or for the
// shard controller, before it looks elsewhere. That is long enough for a
// group to elect a new leader.
const groupPatience = 2 * time.Second

// Sharded talks to a sharded Quorum, in which several data groups each
// store some of the shards. It reads the configuration from the shard
// controller and sends each request to the group that serves the key's
// shard. Shards move when groups join or leave, so that group can be another
// one than before: then the group that is asked says so, and Sharded looks
// for the right one (see shard.Finder) and retries.
//
// It has the same operations as a Client, and the same promises: a write is
// carried out at most once, and operations run one at a time. Its client ID
// and sequence numbers are the same for all groups. A group that refuses a
// request forgets it, and a shard that moves takes along what recognises
// retried requests. So a request can be sent to one group after the other
// unchanged, whether or not an earlier one has carried it out.
type Sharded struct {
	opts Options
	id   uint64
	hc   *http.Client

	mu         sync.Mutex // serializes operations; guards the fields below
	seq        uint64
	controller *cluster
	finder     shard.Finder
	groups     map[string]*cluster // by the addresses of their servers
}

// NewSharded returns a client for the sharded Quorum whose shard controller
// is at opts.Servers.
func NewSharded(opts Options) (*Sharded, error) {
	opts, hc, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Sharded{opts: opts, id: opts.ClientID, hc: hc, controller: newCluster(hc, opts.AttemptTimeout, opts.Servers),
		groups: make(map[string]*cluster)}, nil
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

	i := shard.Of(key)
	s.finder.Look(i)
	var wait backoff
	var obstacle error // what has been in the way
	for {
		step := s.finder.Next()
		if step.Wait && !wait.pause(ctx) || ctx.Err() != nil {
			return reply{}, fmt.Errorf("quorum: %s: gave up: %w (%v)", req.what, ctx.Err(), obstacle)
		}
		if step.Group == shard.NoGroup {
			res, err := s.ask(ctx, step.Ask)
			switch {
			case err != nil:
				obstacle = fmt.Errorf("find the group for shard %d: %w", i, err)
			case step.Ask.Op == shard.OpQuery && res.Config.Num == 0:
				obstacle = errors.New("no group has joined yet")
			}
			s.finder.Heard(step.Ask, res, err)
			continue
		}
		r, err := s.group(step.Servers).doOrGone(ctx, req, groupPatience)
		switch {
		case err != nil:
			obstacle = fmt.Errorf("group %d: %w", step.Group, err)
			s.finder.Silent()
		case r.wrongGroup():
			obstacle = fmt.Errorf("group %d: %s", step.Group, r.message())
			s.finder.Refused(r.goBy())
		default:
			return r, keyError(method, r)
		}
	}
}

// ask sends a question to the shard controller.
func (s *Sharded) ask(ctx context.Context, cmd shard.Command) (shard.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, groupPatience)
	defer cancel()
	cmd.ClientID, cmd.Seq = s.id, max(s.seq, 1)
	return askController(ctx, s.controller, cmd)
}

// group returns the cluster with the given servers. It remembers those it
// has used, and who their leader is.
func (s *Sharded) group(servers []string) *cluster {
	name := strings.Join(servers, " ")
	if s.groups[name] == nil {
		s.groups[name] = newCluster(s.hc, s.opts.AttemptTimeout, servers)
	}
	return s.groups[name]
}

// ShardedStatus describes a whole sharded Quorum.
type ShardedStatus struct {
	// Newest is the newest configuration.
	Newest shard.Config
	// Controller is the status of each of the shard controller's nodes.
	Controller []NodeStatus
	// Groups are all groups that ever joined, by group ID.
	Groups map[shard.GroupID]GroupStatus
}

// GroupStatus describes a data group: what the shard controller knows about
// it, and what its nodes say.
type GroupStatus struct {
	shard.Progress
	Nodes []NodeStatus
}

// Latest returns the status of the node that has come furthest, or false if
// no node answers.
func (g GroupStatus) Latest() (NodeStatus, bool) {
	var best NodeStatus
	found := false
	for _, st := range g.Nodes {
		if st.Err == nil && (!found || st.Applied > best.Applied) {
			best, found = st, true
		}
	}
	return best, found
}

// Status asks the shard controller for the newest configuration and the
// groups, and every node for its status. Nodes that cannot be reached have
// Err set. The error says why the controller's records could not be read;
// the status of its nodes is there even then.
func (s *Sharded) Status(ctx context.Context) (ShardedStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := ShardedStatus{Controller: s.controller.status(ctx), Groups: make(map[shard.GroupID]GroupStatus)}
	ctx, cancel := context.WithTimeout(ctx, s.opts.Timeout)
	defer cancel()
	newest, err := s.ask(ctx, shard.Command{Op: shard.OpQuery, Num: shard.Latest})
	if err != nil {
		return st, err
	}
	st.Newest = newest.Config
	groups, err := s.ask(ctx, shard.Command{Op: shard.OpGroups})
	if err != nil {
		return st, err
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, p := range groups.Groups {
		wg.Go(func() {
			nodes := newCluster(s.hc, s.opts.AttemptTimeout, p.Servers).status(ctx)
			mu.Lock()
			defer mu.Unlock()
			st.Groups[id] = GroupStatus{Progress: p, Nodes: nodes}
		})
	}
	wg.Wait()
	return st, nil
}
