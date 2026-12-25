package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"

	"github.com/gopal089/quorum/shard"
)

// Controller talks to the shard controller of a sharded Quorum: it adds and
// removes data groups and reads configurations. Like a Client, it finds the
// leader, retries, and has every request carried out at most once; it runs
// one operation at a time.
type Controller struct {
	opts Options
	id   uint64

	mu      sync.Mutex // serializes operations; guards the fields below
	seq     uint64
	cluster *cluster
}

// NewController returns a client for the shard controller at opts.Servers.
func NewController(opts Options) (*Controller, error) {
	opts, hc, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Controller{opts: opts, id: opts.ClientID, cluster: newCluster(hc, opts.AttemptTimeout, opts.Servers)}, nil
}

// Join adds groups, each with the base URLs of its servers, and returns the
// new configuration. They are added all together or, on an error, not at
// all. A *StatusError with code 409 means that one of the groups is there
// already, or that one of the servers belongs to another group.
func (c *Controller) Join(ctx context.Context, groups map[shard.GroupID][]string) (shard.Config, error) {
	body, err := json.Marshal(groups)
	if err != nil {
		return shard.Config{}, fmt.Errorf("quorum: encode the groups: %w", err)
	}
	return c.do(ctx, request{method: http.MethodPost, path: "/groups", body: body, what: "add groups"})
}

// Leave removes a group and returns the new configuration. A *StatusError
// with code 404 means that there is no such group, and one with code 409
// that it is the last one, which cannot leave.
func (c *Controller) Leave(ctx context.Context, group shard.GroupID) (shard.Config, error) {
	return c.do(ctx, request{method: http.MethodDelete, path: fmt.Sprintf("/groups/%d", group), what: fmt.Sprintf("remove group %d", group)})
}

// Query returns configuration num, or the newest one if num is
// shard.Latest. The error wraps shard.ErrUnknownConfig if there is no such
// configuration yet.
func (c *Controller) Query(ctx context.Context, num uint64) (shard.Config, error) {
	return c.do(ctx, configRequest(num))
}

// Status asks every node of the controller for its status, in parallel.
// Nodes that cannot be reached have Err set.
func (c *Controller) Status(ctx context.Context) []NodeStatus { return c.cluster.status(ctx) }

func (c *Controller) do(ctx context.Context, req request) (shard.Config, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	c.seq++
	req.clientID, req.seq = c.id, c.seq
	return askController(ctx, c.cluster, req)
}

// configRequest returns the request that reads configuration num.
func configRequest(num uint64) request {
	name := "latest"
	if num != shard.Latest {
		name = strconv.FormatUint(num, 10)
	}
	return request{method: http.MethodGet, path: "/configs/" + name, what: "read configuration " + name}
}

// askController sends a request to the shard controller and returns the
// configuration it answers with.
func askController(ctx context.Context, controller *cluster, req request) (shard.Config, error) {
	r, err := controller.do(ctx, req)
	switch {
	case err != nil:
		return shard.Config{}, err
	case r.status == http.StatusNotFound && req.method == http.MethodGet:
		return shard.Config{}, fmt.Errorf("quorum: %w (%s)", shard.ErrUnknownConfig, r.message())
	case r.status != http.StatusOK:
		return shard.Config{}, r.err()
	}
	var cfg shard.Config
	if err := json.Unmarshal(r.body, &cfg); err != nil {
		return shard.Config{}, fmt.Errorf("quorum: %s: the answer is not a configuration: %w", req.what, err)
	}
	if err := cfg.Validate(); err != nil {
		return shard.Config{}, fmt.Errorf("quorum: %s: the answer is not a possible configuration: %w", req.what, err)
	}
	return cfg, nil
}
