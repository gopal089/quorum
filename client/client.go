package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Defaults for Options fields left zero.
const (
	DefaultTimeout        = 15 * time.Second
	DefaultAttemptTimeout = 3 * time.Second
)

// Options configures a Client, a Controller or a Sharded.
type Options struct {
	// Servers are the base URLs of the cluster's nodes, such as
	// http://127.0.0.1:8081. Any node will do: the client finds the leader.
	// For a Controller and for a Sharded, the cluster is the shard
	// controller.
	Servers []string
	// Timeout bounds one operation, retries included.
	Timeout time.Duration
	// AttemptTimeout bounds one HTTP request to one node.
	AttemptTimeout time.Duration
	// ClientID identifies this client's session for exactly-once writes.
	// Zero picks a random ID. Two clients must never share an ID.
	ClientID uint64
	// Transport is the HTTP transport to use. Nil uses a new default one.
	Transport http.RoundTripper
}

// StatusError is a request the cluster rejected for good, such as an empty
// key (400) or a value that is too large (413). Retrying it would not help.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("quorum: %d %s: %s", e.Code, http.StatusText(e.Code), e.Message)
}

// Client talks to a Quorum cluster. It finds the leader, follows redirects
// from followers, and retries requests that fail or time out. Every retry
// of an operation carries the same client ID and sequence number, so the
// cluster applies each operation at most once, even if an earlier attempt
// did get through.
//
// A Client runs one operation at a time; concurrent calls wait their turn.
// That is what makes exactly-once work: the cluster only remembers each
// client's latest request. Use one Client per goroutine for parallelism.
type Client struct {
	opts Options
	id   uint64

	mu      sync.Mutex // serializes operations; guards the fields below
	seq     uint64
	cluster *cluster
}

// New returns a client for the cluster at opts.Servers.
func New(opts Options) (*Client, error) {
	opts, hc, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Client{opts: opts, id: opts.ClientID, cluster: newCluster(hc, opts.AttemptTimeout, opts.Servers)}, nil
}

// withDefaults checks the options, fills in the ones left zero (a random
// client ID included), and returns the HTTP client to use.
func (o Options) withDefaults() (Options, *http.Client, error) {
	if len(o.Servers) == 0 {
		return o, nil, errors.New("quorum: Options.Servers is empty")
	}
	servers := make([]string, len(o.Servers))
	for i, s := range o.Servers {
		u, err := url.Parse(strings.TrimSpace(s))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return o, nil, fmt.Errorf("quorum: server %q is not an http(s) URL", s)
		}
		servers[i] = u.Scheme + "://" + u.Host
	}
	o.Servers = servers
	if o.Timeout <= 0 {
		o.Timeout = DefaultTimeout
	}
	if o.AttemptTimeout <= 0 {
		o.AttemptTimeout = DefaultAttemptTimeout
	}
	for o.ClientID == 0 {
		var b [8]byte
		if _, err := crand.Read(b[:]); err != nil {
			return o, nil, fmt.Errorf("quorum: pick a client ID: %w", err)
		}
		o.ClientID = binary.LittleEndian.Uint64(b[:])
	}
	if o.Transport == nil {
		o.Transport = &http.Transport{MaxIdleConnsPerHost: 8, IdleConnTimeout: time.Minute}
	}
	return o, &http.Client{
		Transport: o.Transport,
		// Redirects are handled by cluster.do, which remembers the leader.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// ID returns the client's ID.
func (c *Client) ID() uint64 { return c.id }

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.do(ctx, http.MethodPut, key, value)
	return err
}

// Append adds value to the end of key's value, creating key if needed.
func (c *Client) Append(ctx context.Context, key string, value []byte) error {
	_, err := c.do(ctx, http.MethodPost, key, value)
	return err
}

// Delete removes key. Deleting a missing key is not an error.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.do(ctx, http.MethodDelete, key, nil)
	return err
}

// Get returns key's value and whether the key exists. It sees every write
// that finished before Get started.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return getResult(c.do(ctx, http.MethodGet, key, nil))
}

// do runs one operation, retrying until it succeeds, fails for good, or the
// time runs out.
func (c *Client) do(ctx context.Context, method, key string, body []byte) (reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	r, err := c.cluster.do(ctx, keyRequest(method, key, body, c.id, c.seq))
	if err != nil {
		return reply{}, err
	}
	return r, keyError(method, r)
}

// NodeStatus is one node's answer to GET /status.
type NodeStatus struct {
	URL string `json:"-"` // the node asked
	Err error  `json:"-"` // why it could not be asked, if it could not

	ID        uint64 `json:"id"`
	Role      string `json:"role"`
	Term      uint64 `json:"term"`
	Leader    uint64 `json:"leader"`
	LeaderURL string `json:"leader_url"`
	Commit    uint64 `json:"commit"`
	Applied   uint64 `json:"applied"`
	LastIndex uint64 `json:"last_index"`
	// SnapshotIndex is the last entry the node's latest snapshot covers;
	// LogEntries is how many entries its log still holds.
	SnapshotIndex uint64                `json:"snapshot_index"`
	LogEntries    uint64                `json:"log_entries"`
	Keys          int                   `json:"keys"`
	Sessions      int                   `json:"sessions"`
	StateHash     string                `json:"state_hash"`
	Peers         map[string]PeerStatus `json:"peers"`

	// Group is the ID of a data group's node. Shards is how many shards the
	// group serves, Arriving how many it still waits for, and Leaving how
	// many it still has to hand over; it goes on serving some of the last
	// ones until their new owner is ready. ArrivedBytes is how much of the
	// arriving shards is there already. Config is the number of the
	// configuration that the group is at or, for a node of the shard
	// controller, of the newest one it has made. All are 0 for a node of an
	// unsharded cluster.
	Group        uint64 `json:"group"`
	Shards       int    `json:"shards"`
	Arriving     int    `json:"arriving"`
	ArrivedBytes uint64 `json:"arrived_bytes"`
	Leaving      int    `json:"leaving"`
	Config       uint64 `json:"config"`
}

// PeerStatus is one node's view of another.
type PeerStatus struct {
	Addr      string `json:"addr"`
	Reachable bool   `json:"reachable"`
}

// Status asks every node for its status, in parallel. Nodes that cannot be
// reached have Err set.
func (c *Client) Status(ctx context.Context) []NodeStatus { return c.cluster.status(ctx) }

func (c *cluster) status(ctx context.Context) []NodeStatus {
	out := make([]NodeStatus, len(c.servers))
	var wg sync.WaitGroup
	for i, s := range c.servers {
		wg.Go(func() { out[i] = c.nodeStatus(ctx, s) })
	}
	wg.Wait()
	return out
}

func (c *cluster) nodeStatus(ctx context.Context, base string) NodeStatus {
	st := NodeStatus{URL: base}
	ctx, cancel := context.WithTimeout(ctx, c.attemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/status", nil)
	if err != nil {
		st.Err = err
		return st
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		st.Err = err
		return st
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		st.Err = fmt.Errorf("status %d", resp.StatusCode)
		return st
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		st.Err = fmt.Errorf("bad status reply: %w", err)
	}
	return st
}

// ErrNoLeader is returned by Leader when no reachable node is the leader.
var ErrNoLeader = errors.New("quorum: no leader right now")

// Leader returns the status of the node that is currently the leader (the
// one with the highest term, if two claim it during a change of leader).
func (c *Client) Leader(ctx context.Context) (NodeStatus, error) {
	var best NodeStatus
	for _, st := range c.Status(ctx) {
		if st.Err == nil && st.Role == "leader" && st.Term > best.Term {
			best = st
		}
	}
	if best.ID == 0 {
		return best, ErrNoLeader
	}
	return best, nil
}
