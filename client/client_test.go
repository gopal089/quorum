package client_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server/servertest"
)

func newClient(t *testing.T, opts client.Options) *client.Client {
	t.Helper()
	c, err := client.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var ctx = context.Background()

func TestOperations(t *testing.T) {
	cluster := servertest.Start(t, 3)
	c := newClient(t, client.Options{Servers: cluster.URLs()})

	for _, key := range []string{"color", "users/42/name", "hello world", "100%", "ünï/cødé"} {
		if err := c.Put(ctx, key, []byte("v1")); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		if err := c.Append(ctx, key, []byte("+v2")); err != nil {
			t.Fatalf("Append(%q): %v", key, err)
		}
		v, found, err := c.Get(ctx, key)
		if err != nil || !found || string(v) != "v1+v2" {
			t.Fatalf("Get(%q) = %q, %v, %v; want v1+v2", key, v, found, err)
		}
		if err := c.Delete(ctx, key); err != nil {
			t.Fatalf("Delete(%q): %v", key, err)
		}
		if v, found, err := c.Get(ctx, key); err != nil || found || v != nil {
			t.Fatalf("Get(%q) after Delete = %q, %v, %v", key, v, found, err)
		}
	}
}

func TestFollowsRedirectFromAFollower(t *testing.T) {
	cluster := servertest.Start(t, 3)
	leader := cluster.Leader()
	follower := leader%3 + 1
	// The client only knows a follower; the follower's redirect leads it on.
	c := newClient(t, client.Options{Servers: []string{cluster.URL(follower)}})
	if err := c.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put through a follower: %v", err)
	}
	if v, _, err := c.Get(ctx, "k"); err != nil || string(v) != "v" {
		t.Fatalf("Get = %q, %v", v, err)
	}
}

func TestKeepsWorkingWhenTheLeaderStops(t *testing.T) {
	cluster := servertest.Start(t, 3)
	c := newClient(t, client.Options{Servers: cluster.URLs()})
	if err := c.Append(ctx, "log", []byte("a;")); err != nil {
		t.Fatal(err)
	}
	cluster.StopNode(cluster.Leader())
	if err := c.Append(ctx, "log", []byte("b;")); err != nil {
		t.Fatalf("Append after the leader stopped: %v", err)
	}
	if v, _, err := c.Get(ctx, "log"); err != nil || string(v) != "a;b;" {
		t.Fatalf("log = %q, %v; want a;b;", v, err)
	}
}

// lossyProxy forwards requests to a node but throws away the first n
// replies, answering 503 instead, as if the network lost them after the
// node did the work.
type lossyProxy struct {
	target string
	lose   atomic.Int32
}

func (p *lossyProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	req, _ := http.NewRequestWithContext(r.Context(), r.Method, p.target+r.URL.RequestURI(), bytes.NewReader(body))
	req.Header = r.Header.Clone()
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if p.lose.Add(-1) >= 0 {
		http.Error(w, "reply lost on the way back", http.StatusServiceUnavailable)
		return
	}
	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(respBody)
}

// TestRetryAfterALostReplyAppliesOnce is the exactly-once promise end to
// end: the node applies an APPEND, the reply is lost, the client retries
// the same request, and the value contains it once.
func TestRetryAfterALostReplyAppliesOnce(t *testing.T) {
	cluster := servertest.Start(t, 3)
	proxy := &lossyProxy{target: cluster.URL(cluster.Leader())}
	proxy.lose.Store(1)
	front := httptest.NewServer(proxy)
	defer front.Close()

	c := newClient(t, client.Options{Servers: []string{front.URL}})
	if err := c.Append(ctx, "log", []byte("once;")); err != nil {
		t.Fatalf("Append through a lossy network: %v", err)
	}
	reader := newClient(t, client.Options{Servers: cluster.URLs()})
	if v, _, err := reader.Get(ctx, "log"); err != nil || string(v) != "once;" {
		t.Fatalf("log = %q, %v; want %q: the retry was applied a second time", v, err, "once;")
	}
}

func TestPermanentErrorsAreNotRetried(t *testing.T) {
	cluster := servertest.Start(t, 1)
	c := newClient(t, client.Options{Servers: cluster.URLs()})
	var se *client.StatusError
	if err := c.Put(ctx, "", []byte("v")); !errors.As(err, &se) || se.Code != http.StatusBadRequest {
		t.Fatalf("Put with an empty key = %v, want a 400 StatusError", err)
	}
	if err := c.Put(ctx, "k", make([]byte, 2<<20)); !errors.As(err, &se) || se.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("Put of 2 MiB = %v, want a 413 StatusError", err)
	}
}

func TestGivesUpWithoutAMajority(t *testing.T) {
	cluster := servertest.Start(t, 3)
	c := newClient(t, client.Options{Servers: cluster.URLs(), Timeout: 700 * time.Millisecond, AttemptTimeout: 200 * time.Millisecond})
	cluster.Leader()
	cluster.StopNode(2)
	cluster.StopNode(3)
	err := c.Put(ctx, "k", []byte("v"))
	if err == nil || !strings.Contains(err.Error(), "gave up") {
		t.Fatalf("Put without a majority = %v, want it to give up", err)
	}
}

func TestStatusAndLeader(t *testing.T) {
	cluster := servertest.Start(t, 3)
	leader := cluster.Leader()
	c := newClient(t, client.Options{Servers: cluster.URLs()})
	if err := c.Put(ctx, "k", []byte("v")); err != nil { // makes sure everyone knows the leader
		t.Fatal(err)
	}
	statuses := c.Status(ctx)
	if len(statuses) != 3 {
		t.Fatalf("got %d statuses", len(statuses))
	}
	leaders := 0
	for _, st := range statuses {
		if st.Err != nil {
			t.Fatalf("%s: %v", st.URL, st.Err)
		}
		if st.Role == "leader" {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("%d nodes report being leader", leaders)
	}
	// The leader can change between two looks (on a busy machine an
	// election timeout can run out), so compare with the current leader,
	// looking again a few times if they differ.
	var got client.NodeStatus
	var err error
	for range 20 {
		leader = cluster.Leader()
		if got, err = c.Leader(ctx); err == nil && got.ID == leader {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || got.ID != leader {
		t.Fatalf("Leader() = n%d, %v; want n%d", got.ID, err, leader)
	}

	stopped := leader%3 + 1
	cluster.StopNode(stopped)
	if st := c.Status(ctx)[stopped-1]; st.Err == nil {
		t.Fatalf("status of a stopped node has no error: %+v", st)
	}
}

func TestConcurrentCallsAreSerialized(t *testing.T) {
	cluster := servertest.Start(t, 3)
	c := newClient(t, client.Options{Servers: cluster.URLs()})
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			if err := c.Append(ctx, "log", []byte(fmt.Sprintf("%d;", i))); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	v, _, err := c.Get(ctx, "log")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if n := strings.Count(";"+string(v), fmt.Sprintf(";%d;", i)); n != 1 {
			t.Fatalf("token %d appears %d times in %q", i, n, v)
		}
	}
}

func TestNewValidatesServers(t *testing.T) {
	for _, servers := range [][]string{nil, {"not a url"}, {"ftp://host:1"}, {"http://"}} {
		if _, err := client.New(client.Options{Servers: servers}); err == nil {
			t.Errorf("New(%q) succeeded", servers)
		}
	}
	c := newClient(t, client.Options{Servers: []string{"http://127.0.0.1:1/some/path"}, ClientID: 42})
	if c.ID() != 42 {
		t.Fatalf("ID = %d, want 42", c.ID())
	}
	if a, b := newClient(t, client.Options{Servers: []string{"http://h:1"}}), newClient(t, client.Options{Servers: []string{"http://h:1"}}); a.ID() == b.ID() || a.ID() == 0 {
		t.Fatalf("random client IDs %d and %d", a.ID(), b.ID())
	}
}
