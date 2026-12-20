package client

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// HTTP headers understood by Quorum servers.
const (
	headerClientID  = "Quorum-Client-Id"
	headerSeq       = "Quorum-Seq"
	headerDuplicate = "Quorum-Duplicate"
)

// Defaults for Options fields left zero.
const (
	DefaultTimeout        = 15 * time.Second
	DefaultAttemptTimeout = 3 * time.Second
)

// Options configures a Client.
type Options struct {
	// Servers are the base URLs of the cluster's nodes, such as
	// http://127.0.0.1:8081. Any node will do: the client finds the leader.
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
	opts    Options
	servers []string
	hc      *http.Client
	id      uint64

	mu     sync.Mutex // serializes operations; guards the fields below
	seq    uint64
	leader string // base URL of the last known leader, or ""
	next   int    // round-robin position when the leader is unknown
}

// New returns a client for the cluster at opts.Servers.
func New(opts Options) (*Client, error) {
	if len(opts.Servers) == 0 {
		return nil, errors.New("quorum: Options.Servers is empty")
	}
	var servers []string
	for _, s := range opts.Servers {
		u, err := url.Parse(strings.TrimSpace(s))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("quorum: server %q is not an http(s) URL", s)
		}
		servers = append(servers, u.Scheme+"://"+u.Host)
	}
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultTimeout
	}
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = DefaultAttemptTimeout
	}
	id := opts.ClientID
	for id == 0 {
		var b [8]byte
		if _, err := crand.Read(b[:]); err != nil {
			return nil, fmt.Errorf("quorum: pick a client ID: %w", err)
		}
		id = binary.LittleEndian.Uint64(b[:])
	}
	transport := opts.Transport
	if transport == nil {
		transport = &http.Transport{MaxIdleConnsPerHost: 8, IdleConnTimeout: time.Minute}
	}
	return &Client{
		opts:    opts,
		servers: servers,
		id:      id,
		hc: &http.Client{
			Transport: transport,
			// Redirects are handled by do, which remembers the leader.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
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

// Get returns key's value and whether the key exists. The read goes through
// the Raft log, so it sees every write that finished before Get started.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	r, err := c.do(ctx, http.MethodGet, key, nil)
	if err != nil {
		return nil, false, err
	}
	return r.body, r.status == http.StatusOK, nil
}

type reply struct {
	status    int
	body      []byte
	duplicate bool
}

// do runs one operation, retrying until it succeeds, fails for good, or the
// time runs out.
func (c *Client) do(ctx context.Context, method, key string, body []byte) (reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	seq := c.seq
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()

	var lastErr error
	delay := 20 * time.Millisecond
	redirects := 0
	for attempt := 1; ; attempt++ {
		target := c.target()
		r, header, err := c.attempt(ctx, method, target, key, body, seq)
		switch {
		case err != nil:
			lastErr = err
			c.forget(target)
		case r.status == http.StatusTemporaryRedirect || r.status == http.StatusMisdirectedRequest:
			lastErr = fmt.Errorf("%s is not the leader", target)
			if leader := baseURL(header.Get("Location")); leader != "" && redirects < 5 {
				c.leader = leader
				redirects++
				continue // go straight to the leader
			}
			c.forget(target)
		case r.status == http.StatusServiceUnavailable || r.status >= 500:
			// No leader yet, a leadership change, or a timeout. The request
			// may or may not have been applied: retry it as is.
			lastErr = fmt.Errorf("%s: %d %s", target, r.status, strings.TrimSpace(string(r.body)))
			c.forget(target)
		case r.status/100 == 2 || (r.status == http.StatusNotFound && method == http.MethodGet):
			c.leader = target
			return r, nil
		default:
			c.leader = target
			return r, &StatusError{Code: r.status, Message: strings.TrimSpace(string(r.body))}
		}

		redirects = 0
		select {
		case <-time.After(delay):
			delay = min(2*delay, 500*time.Millisecond)
		case <-ctx.Done():
			return reply{}, fmt.Errorf("quorum: %s %s: gave up after %d attempts: %w (last error: %v)",
				method, key, attempt, ctx.Err(), lastErr)
		}
	}
}

// attempt sends one HTTP request.
func (c *Client) attempt(ctx context.Context, method, base, key string, body []byte, seq uint64) (reply, http.Header, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, base+"/kv/"+url.PathEscape(key), bytes.NewReader(body))
	if err != nil {
		return reply{}, nil, err
	}
	req.Header.Set(headerClientID, strconv.FormatUint(c.id, 10))
	req.Header.Set(headerSeq, strconv.FormatUint(seq, 10))
	resp, err := c.hc.Do(req)
	if err != nil {
		return reply{}, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return reply{}, nil, err
	}
	return reply{status: resp.StatusCode, body: data, duplicate: resp.Header.Get(headerDuplicate) == "true"},
		resp.Header, nil
}

// target is the node to try next: the leader if known, otherwise the next
// node in turn.
func (c *Client) target() string {
	if c.leader != "" {
		return c.leader
	}
	t := c.servers[c.next%len(c.servers)]
	c.next++
	return t
}

// forget drops the leader if it is target, so the next try moves on.
func (c *Client) forget(target string) {
	if c.leader == target {
		c.leader = ""
	}
}

// baseURL reduces a Location such as http://h:1/kv/x to http://h:1.
func baseURL(location string) string {
	u, err := url.Parse(location)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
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
}

// PeerStatus is one node's view of another.
type PeerStatus struct {
	Addr      string `json:"addr"`
	Reachable bool   `json:"reachable"`
}

// Status asks every node for its status, in parallel. Nodes that cannot be
// reached have Err set.
func (c *Client) Status(ctx context.Context) []NodeStatus {
	out := make([]NodeStatus, len(c.servers))
	var wg sync.WaitGroup
	for i, s := range c.servers {
		wg.Go(func() { out[i] = c.status(ctx, s) })
	}
	wg.Wait()
	return out
}

func (c *Client) status(ctx context.Context, base string) NodeStatus {
	st := NodeStatus{URL: base}
	ctx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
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
