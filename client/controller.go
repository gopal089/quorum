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
//
// The new groups take over some shards from the others. That takes a while,
// and it goes on by itself: Groups says how far it is.
func (c *Controller) Join(ctx context.Context, groups map[shard.GroupID][]string) (shard.Config, error) {
	res, err := c.Do(ctx, shard.Command{Op: shard.OpJoin, Groups: groups})
	return res.Config, err
}

// Leave removes a group and returns the new configuration. A *StatusError
// with code 404 means that there is no such group, and one with code 409
// that it is the last one, which cannot leave.
//
// The group still has to hand over its shards to the others, so it must
// keep running until Groups says that it can be stopped.
func (c *Controller) Leave(ctx context.Context, group shard.GroupID) (shard.Config, error) {
	res, err := c.Do(ctx, shard.Command{Op: shard.OpLeave, Group: group})
	return res.Config, err
}

// Query returns configuration num, or the newest one if num is
// shard.Latest. The error wraps shard.ErrUnknownConfig if there is no such
// configuration yet.
func (c *Controller) Query(ctx context.Context, num uint64) (shard.Config, error) {
	res, err := c.Do(ctx, shard.Command{Op: shard.OpQuery, Num: num})
	return res.Config, err
}

// Groups returns every group that ever joined, and how far it has come in
// moving shards. For one that has left, shard.Progress.SafeToStop says
// whether it can be shut down.
func (c *Controller) Groups(ctx context.Context) (map[shard.GroupID]shard.Progress, error) {
	res, err := c.Do(ctx, shard.Command{Op: shard.OpGroups})
	return res.Groups, err
}

// Do sends any command to the shard controller, with this client's ID and
// its next sequence number.
func (c *Controller) Do(ctx context.Context, cmd shard.Command) (shard.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	c.seq++
	cmd.ClientID, cmd.Seq = c.id, c.seq
	return askController(ctx, c.cluster, cmd)
}

// Status asks every node of the controller for its status, in parallel.
// Nodes that cannot be reached have Err set.
func (c *Controller) Status(ctx context.Context) []NodeStatus { return c.cluster.status(ctx) }

// askController sends a command to the shard controller and returns its
// answer.
func askController(ctx context.Context, controller *cluster, cmd shard.Command) (shard.Result, error) {
	req, err := controllerRequest(cmd)
	if err != nil {
		return shard.Result{}, err
	}
	r, err := controller.do(ctx, req)
	switch {
	case err != nil:
		return shard.Result{}, err
	case r.status == http.StatusNotFound && cmd.Op == shard.OpQuery:
		return shard.Result{}, fmt.Errorf("quorum: %w (%s)", shard.ErrUnknownConfig, r.message())
	case r.status/100 != 2:
		return shard.Result{}, r.err()
	}
	var res shard.Result
	switch cmd.Op {
	case shard.OpFinish: // there is nothing more to say
		return res, nil
	case shard.OpGroups:
		if err := json.Unmarshal(r.body, &res.Groups); err != nil {
			return res, fmt.Errorf("quorum: %s: the answer is not a list of groups: %w", req.what, err)
		}
		return res, nil
	}
	if err := json.Unmarshal(r.body, &res.Config); err != nil {
		return shard.Result{}, fmt.Errorf("quorum: %s: the answer is not a configuration: %w", req.what, err)
	}
	if err := res.Config.Validate(); err != nil {
		return shard.Result{}, fmt.Errorf("quorum: %s: the answer is not a possible configuration: %w", req.what, err)
	}
	if cmd.Op == shard.OpQuery && cmd.Num != shard.Latest && cmd.Num != res.Config.Num {
		return shard.Result{}, fmt.Errorf("quorum: %s: the answer is configuration %d", req.what, res.Config.Num)
	}
	return res, nil
}

// controllerRequest returns the HTTP request for a command.
func controllerRequest(cmd shard.Command) (request, error) {
	req := request{method: http.MethodGet, clientID: cmd.ClientID, seq: cmd.Seq}
	switch cmd.Op {
	case shard.OpJoin:
		body, err := json.Marshal(cmd.Groups)
		if err != nil {
			return req, fmt.Errorf("quorum: encode the groups: %w", err)
		}
		req.method, req.path, req.body, req.what = http.MethodPost, "/groups", body, "add groups"
	case shard.OpLeave:
		req.method, req.path, req.what = http.MethodDelete, fmt.Sprintf("/groups/%d", cmd.Group), fmt.Sprintf("remove group %d", cmd.Group)
	case shard.OpQuery:
		name := "latest"
		if cmd.Num != shard.Latest {
			name = strconv.FormatUint(cmd.Num, 10)
		}
		req.path, req.what = "/configs/"+name, "read configuration "+name
	case shard.OpFinish:
		req.method, req.path = http.MethodPut, fmt.Sprintf("/groups/%d/finished/%d", cmd.Group, cmd.Num)
		req.what = fmt.Sprintf("report that group %d has finished configuration %d", cmd.Group, cmd.Num)
	case shard.OpGroups:
		req.path, req.what = "/groups", "read how far the groups are"
	default:
		return req, fmt.Errorf("quorum: %w: unknown op %d", shard.ErrInvalidCommand, uint8(cmd.Op))
	}
	return req, nil
}
