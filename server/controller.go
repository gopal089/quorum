package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

// Controller is one node of the shard controller, the Raft cluster that
// decides which data group owns which shard: a node that replicates a
// shard.Controller instead of a key-value store.
type Controller struct {
	*node[shard.Command, shard.Result]
	view atomic.Pointer[controllerView]
}

// controllerView is what the status page says about the replicated state.
// The state itself belongs to the node's loop, which publishes a new view
// whenever the state changes.
type controllerView struct {
	newest shard.Config
	hash   uint64
}

// OpenController starts a node of the shard controller. cfg is the same as
// for Open.
func OpenController(cfg Config) (*Controller, error) {
	state := shard.NewController()
	n, err := newNode(cfg, func(rc replica.Config) (*replica.Machine[shard.Command, shard.Result], error) {
		return replica.NewMachine(rc, state)
	})
	if err != nil {
		return nil, err
	}
	c := &Controller{node: n}
	n.replicates = "shard configurations"
	n.ownMetrics = func(w io.Writer) {
		newest := c.view.Load().newest
		writeGauge(w, "quorum_config_number", "Number of the newest configuration.", float64(newest.Num))
		writeGauge(w, "quorum_config_groups", "Data groups in the newest configuration.", float64(len(newest.Groups)))
	}
	n.changed = func() error {
		newest, err := state.Query(shard.Latest)
		if err != nil {
			return fmt.Errorf("server: read the newest configuration: %w", err)
		}
		if old := c.view.Load(); old != nil && newest.Num > old.newest.Num {
			n.log.Info("new configuration", "number", newest.Num, "groups", len(newest.Groups))
		}
		c.view.Store(&controllerView{newest: newest, hash: state.Hash()})
		return nil
	}
	if err := n.changed(); err != nil {
		n.abandon()
		return nil, err
	}
	n.start()
	return c, nil
}

// Do runs one command through Raft, as Server.Do does for keys. The errors
// of the shard controller, such as shard.ErrGroupExists, are answers: the
// command was carried out, and changed nothing.
func (c *Controller) Do(ctx context.Context, cmd shard.Command) (shard.Result, error) {
	if err := cmd.Validate(); err != nil {
		return shard.Result{}, err
	}
	latency := &c.metrics.proposals
	if cmd.ReadOnly() {
		latency = &c.metrics.reads
	}
	return c.do(ctx, cmd, latency)
}

// Status returns this node's current status.
func (c *Controller) Status() NodeStatus {
	ns, v := c.nodeStatus(), c.view.Load()
	ns.Config = v.newest.Num
	ns.StateHash = fmt.Sprintf("%016x", v.hash)
	return ns
}

// maxJoinBytes bounds the body of a request to add groups.
const maxJoinBytes = 1 << 20

// Handler returns the shard controller's API. Configurations are JSON:
// {"num": 1, "shards": [the owner of each shard], "groups": {"1": [the base
// URLs of its servers], ...}}.
//
//	POST   /groups         add groups; the body lists them as above  -> 200, the new configuration
//	DELETE /groups/{id}    remove a group                            -> 200, the new configuration
//	GET    /groups         how far each group has come (see below)   -> 200
//	GET    /configs/{num}  read a configuration, or "latest"         -> 200, or 404
//	PUT    /groups/{id}/finished/{num}  a group reports that it has
//	                       finished a configuration                  -> 204
//	GET    /status         this node's Raft status, as JSON          -> 200
//	GET    /metrics        metrics in the Prometheus text format     -> 200
//	GET    /healthz        liveness check                            -> 200
//
// GET /groups answers with a shard.Progress for each group that ever joined,
// by group ID. For a group that has left, "safe_to_stop" says whether it can
// be shut down and its data deleted.
//
// Adding and removing groups needs Quorum-Client-Id and Quorum-Seq, so that
// a retry can be recognised. It is refused with 409 if a group is there
// already, if one of its servers belongs to another group, or if the group
// to remove is the last one, and with 404 if there is no group to remove.
// Redirects to the leader and 503 are as for Server.Handler.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /groups", c.handleJoin)
	mux.HandleFunc("DELETE /groups/{id}", c.handleLeave)
	mux.HandleFunc("GET /groups", c.handleGroups)
	mux.HandleFunc("PUT /groups/{id}/finished/{num}", c.handleFinish)
	mux.HandleFunc("GET /configs/{num}", c.handleQuery)
	c.registerNodeAPI(mux, c.Status)
	return mux
}

func (c *Controller) handleJoin(w http.ResponseWriter, r *http.Request) {
	groups := make(map[shard.GroupID][]string)
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJoinBytes)).Decode(&groups); err != nil {
		http.Error(w, `the body must be JSON like {"1": ["http://host:port", ...], "2": [...]}: `+err.Error(), http.StatusBadRequest)
		return
	}
	for id, servers := range groups {
		for i, s := range servers {
			base, err := baseURL(s)
			if err != nil {
				http.Error(w, fmt.Sprintf("group %d: %v", id, err), http.StatusBadRequest)
				return
			}
			servers[i] = base
		}
	}
	c.change(w, r, shard.Command{Op: shard.OpJoin, Groups: groups})
}

// baseURL reduces a server's address to its scheme, host and port, so that
// the same server is always written the same way: that is how the shard
// controller notices one that is listed in two groups.
func baseURL(s string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(s))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("server %q is not an http(s) URL", s)
	}
	return u.Scheme + "://" + strings.ToLower(u.Host), nil
}

func (c *Controller) handleLeave(w http.ResponseWriter, r *http.Request) {
	if id, ok := groupID(w, r); ok {
		c.change(w, r, shard.Command{Op: shard.OpLeave, Group: id})
	}
}

// groupID returns the group in the request's path. If it is not a number,
// groupID answers the request, and returns false.
func groupID(w http.ResponseWriter, r *http.Request) (shard.GroupID, bool) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "the group's ID must be a number", http.StatusBadRequest)
		return 0, false
	}
	return shard.GroupID(id), true
}

func (c *Controller) handleGroups(w http.ResponseWriter, r *http.Request) {
	c.reply(w, r, shard.Command{Op: shard.OpGroups})
}

func (c *Controller) handleFinish(w http.ResponseWriter, r *http.Request) {
	id, ok := groupID(w, r)
	if !ok {
		return
	}
	num, err := strconv.ParseUint(r.PathValue("num"), 10, 64)
	if err != nil {
		http.Error(w, "the configuration must be a number", http.StatusBadRequest)
		return
	}
	c.reply(w, r, shard.Command{Op: shard.OpFinish, Group: id, Num: num})
}

// change carries out a JOIN or LEAVE.
func (c *Controller) change(w http.ResponseWriter, r *http.Request, cmd shard.Command) {
	var err error
	if cmd.ClientID, cmd.Seq, err = clientHeaders(r); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c.reply(w, r, cmd)
}

func (c *Controller) handleQuery(w http.ResponseWriter, r *http.Request) {
	num := shard.Latest
	if s := r.PathValue("num"); s != "latest" {
		var err error
		if num, err = strconv.ParseUint(s, 10, 64); err != nil {
			http.Error(w, `the configuration must be a number or "latest"`, http.StatusBadRequest)
			return
		}
	}
	c.reply(w, r, shard.Command{Op: shard.OpQuery, Num: num})
}

// reply runs cmd and answers with its result.
func (c *Controller) reply(w http.ResponseWriter, r *http.Request, cmd shard.Command) {
	ctx, cancel := context.WithTimeout(r.Context(), c.cfg.RequestTimeout)
	defer cancel()
	res, err := c.Do(ctx, cmd)
	if err != nil {
		c.writeError(w, r, err, shardErrorStatus(err))
		return
	}
	if res.Duplicate {
		w.Header().Set(HeaderDuplicate, "true")
	}
	switch cmd.Op {
	case shard.OpGroups:
		writeJSON(w, res.Groups)
	case shard.OpFinish:
		w.WriteHeader(http.StatusNoContent)
	default:
		writeJSON(w, res.Config)
	}
}

// shardErrorStatus returns the HTTP status for an error of the shard
// controller, or 0 for any other error.
func shardErrorStatus(err error) int {
	switch {
	case errors.Is(err, shard.ErrInvalidCommand):
		return http.StatusBadRequest
	case errors.Is(err, shard.ErrUnknownConfig), errors.Is(err, shard.ErrUnknownGroup):
		return http.StatusNotFound
	case errors.Is(err, shard.ErrGroupExists), errors.Is(err, shard.ErrServerInUse), errors.Is(err, shard.ErrLastGroup),
		errors.Is(err, shard.ErrStaleRequest):
		return http.StatusConflict
	default:
		return 0
	}
}
