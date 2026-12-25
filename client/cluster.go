package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// HTTP headers understood by Quorum servers.
const (
	headerClientID   = "Quorum-Client-Id"
	headerSeq        = "Quorum-Seq"
	headerWrongGroup = "Quorum-Wrong-Group"
)

// cluster finds its way around one Raft cluster: it remembers which node
// leads, follows redirects, and retries until it has an answer. It is not
// safe for concurrent use.
type cluster struct {
	hc             *http.Client
	attemptTimeout time.Duration
	servers        []string // the nodes' base URLs

	leader string // base URL of the last known leader, or ""
	next   int    // round-robin position when the leader is unknown
}

func newCluster(hc *http.Client, attemptTimeout time.Duration, servers []string) *cluster {
	return &cluster{hc: hc, attemptTimeout: attemptTimeout, servers: servers}
}

// request is one request to a cluster. Every attempt to send it carries the
// same client ID and sequence number, so it is carried out at most once.
type request struct {
	method, path  string
	body          []byte
	clientID, seq uint64
	what          string // names it in errors, such as "PUT color"
}

type reply struct {
	status int
	header http.Header
	body   []byte
}

func (r reply) message() string { return strings.TrimSpace(string(r.body)) }

// wrongGroup reports whether a data group refused the request because it
// does not serve the key's shard. goBy is then the number of the
// configuration to go by for this shard, 0 if the group does not know any.
func (r reply) wrongGroup() bool { return r.header.Get(headerWrongGroup) != "" }

func (r reply) goBy() uint64 {
	num, _ := strconv.ParseUint(r.header.Get(headerWrongGroup), 10, 64)
	return num
}

func (r reply) err() error { return &StatusError{Code: r.status, Message: r.message()} }

// keyRequest returns the request that reads or writes key.
func keyRequest(method, key string, body []byte, clientID, seq uint64) request {
	return request{method: method, path: "/kv/" + url.PathEscape(key), body: body, clientID: clientID, seq: seq, what: method + " " + key}
}

// keyError returns the error that a reply to a keyRequest stands for, or
// nil if it succeeded. A key that is not there is not an error for a GET.
func keyError(method string, r reply) error {
	if r.status/100 == 2 || (r.status == http.StatusNotFound && method == http.MethodGet) {
		return nil
	}
	return r.err()
}

// getResult turns the answer to a GET into what Get returns.
func getResult(r reply, err error) (value []byte, found bool, _ error) {
	if err != nil || r.status != http.StatusOK {
		return nil, false, err
	}
	return r.body, true, nil
}

// do sends req until a node gives a final answer, good or bad, or ctx ends.
// While there is no leader, or nobody answers, it keeps trying.
func (c *cluster) do(ctx context.Context, req request) (reply, error) {
	return c.try(ctx, req, 0)
}

// doOrGone is do for a cluster that may have been shut down for good. It
// gives up after the given time, or as soon as none of the nodes can be
// reached.
func (c *cluster) doOrGone(ctx context.Context, req request, patience time.Duration) (reply, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	return c.try(ctx, req, len(c.servers))
}

// try is do, but if maxDead is not 0, it gives up after that many nodes in a
// row could not be reached.
func (c *cluster) try(ctx context.Context, req request, maxDead int) (reply, error) {
	var lastErr error
	var wait backoff
	redirects, dead := 0, 0
	for attempt := 1; ; attempt++ {
		target := c.target()
		r, err := c.attempt(ctx, target, req)
		if dead++; err == nil {
			dead = 0
		}
		switch {
		case err != nil:
			lastErr = err
			c.forget(target)
			if dead == maxDead {
				return reply{}, fmt.Errorf("quorum: %s: none of the nodes can be reached: %w", req.what, err)
			}
		case r.wrongGroup():
			// It may come from a leader that has been replaced without knowing it,
			// so the next request had better ask around again.
			c.forget(target)
			return r, nil
		case r.status == http.StatusTemporaryRedirect || r.status == http.StatusMisdirectedRequest:
			lastErr = fmt.Errorf("%s is not the leader", target)
			if leader := baseURL(r.header.Get("Location")); leader != "" && redirects < 5 {
				c.leader = leader
				redirects++
				continue // go straight to the leader
			}
			c.forget(target)
		case r.status >= 500:
			// No leader yet, a leadership change, or a timeout. The request
			// may or may not have been applied: retry it as is.
			lastErr = fmt.Errorf("%s: %d %s", target, r.status, r.message())
			c.forget(target)
		default:
			c.leader = target
			return r, nil
		}

		redirects = 0
		if !wait.pause(ctx) {
			return reply{}, fmt.Errorf("quorum: %s: gave up after %d attempts: %w (last error: %v)",
				req.what, attempt, ctx.Err(), lastErr)
		}
	}
}

// attempt sends one HTTP request.
func (c *cluster) attempt(ctx context.Context, base string, req request) (reply, error) {
	ctx, cancel := context.WithTimeout(ctx, c.attemptTimeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, req.method, base+req.path, bytes.NewReader(req.body))
	if err != nil {
		return reply{}, err
	}
	hr.Header.Set(headerClientID, strconv.FormatUint(req.clientID, 10))
	hr.Header.Set(headerSeq, strconv.FormatUint(req.seq, 10))
	resp, err := c.hc.Do(hr)
	if err != nil {
		return reply{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return reply{}, err
	}
	return reply{status: resp.StatusCode, header: resp.Header, body: data}, nil
}

// target is the node to try next: the leader if known, otherwise the next
// node in turn.
func (c *cluster) target() string {
	if c.leader != "" {
		return c.leader
	}
	t := c.servers[c.next%len(c.servers)]
	c.next++
	return t
}

// forget drops the leader if it is target, so the next try moves on.
func (c *cluster) forget(target string) {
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

// backoff spaces out retries: 20 ms at first, then twice as long each time,
// up to half a second.
type backoff struct{ delay time.Duration }

// pause waits until it is time for the next try. It returns false if ctx
// ends first.
func (b *backoff) pause(ctx context.Context) bool {
	b.delay = min(max(2*b.delay, 20*time.Millisecond), 500*time.Millisecond)
	select {
	case <-time.After(b.delay):
		return true
	case <-ctx.Done():
		return false
	}
}
