//go:build unix

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gopal089/quorum/server"
)

// listenLine matches the server's startup log line and captures its address.
var listenLine = regexp.MustCompile(`msg=listening addr=(\S+)`)

// serverProc is a quorum-server running as a separate OS process.
type serverProc struct {
	cmd    *exec.Cmd
	base   string // "http://127.0.0.1:port"
	client *http.Client
	output *syncBuffer   // everything the server logged
	exited chan struct{} // closed when its stderr hits EOF, i.e. it exited
}

// startServer starts a one-node cluster on a random port using dataDir and
// waits until the node has elected itself and accepts writes.
func startServer(t *testing.T, dataDir string) *serverProc {
	t.Helper()
	p := startProcess(t, "--data-dir", dataDir, "--addr", "127.0.0.1:0")
	p.waitForRole(t, "leader")
	return p
}

// startProcess starts quorum-server with args and waits until it is
// accepting HTTP requests.
func startProcess(t *testing.T, args ...string) *serverProc {
	t.Helper()
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), childEnv+"=1")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	p := &serverProc{
		cmd:    cmd,
		client: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{}},
		output: &syncBuffer{},
		exited: make(chan struct{}),
	}
	addr := make(chan string, 1)
	go func() {
		defer close(p.exited)
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			p.output.writeLine(sc.Text())
			if m := listenLine.FindStringSubmatch(sc.Text()); m != nil {
				select {
				case addr <- m[1]:
				default:
				}
			}
		}
		_, _ = io.Copy(io.Discard, stderr) // keep draining if a line was too long
	}()
	t.Cleanup(func() {
		p.client.CloseIdleConnections()
		if p.cmd.ProcessState == nil { // still running: don't leak it
			_ = p.cmd.Process.Kill()
			<-p.exited
			_ = p.cmd.Wait()
		}
	})

	select {
	case a := <-addr:
		p.base = "http://" + a
	case <-p.exited:
		t.Fatalf("server exited before it started listening:\n%s", p.output)
	case <-time.After(30 * time.Second):
		t.Fatalf("server did not start within 30s:\n%s", p.output)
	}
	return p
}

// status fetches the node's GET /status.
func (p *serverProc) status() (server.NodeStatus, error) {
	var st server.NodeStatus
	resp, err := p.client.Get(p.base + "/status")
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

// waitForRole waits until the node reports the given Raft role.
func (p *serverProc) waitForRole(t *testing.T, role string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if st, err := p.status(); err == nil && st.Role == role {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node did not become %s within 15s:\n%s", role, p.output)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// sigkill kills the server with SIGKILL: no signal handler, no deferred
// cleanup, no chance to flush anything. Exactly like a crash.
func (p *serverProc) sigkill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("send SIGKILL: %v", err)
	}
	p.wait(t)
	ws, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("server did not die from SIGKILL: %v", p.cmd.ProcessState)
	}
	p.client.CloseIdleConnections()
}

// wait waits for the process to exit and reaps it.
func (p *serverProc) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.exited:
	case <-time.After(30 * time.Second):
		t.Fatalf("server did not exit within 30s:\n%s", p.output)
	}
	_ = p.cmd.Wait() // a non-nil error just reports how it exited
}

func (p *serverProc) url(key string) string { return p.base + "/kv/" + url.PathEscape(key) }

func (p *serverProc) do(method, key, body string) (int, string, error) {
	req, err := http.NewRequest(method, p.url(key), strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

// put returns nil only if the server acknowledged the write.
func (p *serverProc) put(key, value string) error {
	status, body, err := p.do(http.MethodPut, key, value)
	if err != nil {
		return err
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("PUT %s: status %d: %s", key, status, body)
	}
	return nil
}

func (p *serverProc) del(key string) error {
	status, body, err := p.do(http.MethodDelete, key, "")
	if err != nil {
		return err
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("DELETE %s: status %d: %s", key, status, body)
	}
	return nil
}

func (p *serverProc) get(key string) (value string, found bool, err error) {
	status, body, err := p.do(http.MethodGet, key, "")
	switch {
	case err != nil:
		return "", false, err
	case status == http.StatusOK:
		return body, true, nil
	case status == http.StatusNotFound:
		return "", false, nil
	default:
		return "", false, fmt.Errorf("GET %s: status %d: %s", key, status, body)
	}
}

// checkState fails unless every key in want has its value and every key in
// gone is missing.
func (p *serverProc) checkState(t *testing.T, want map[string]string, gone []string) {
	t.Helper()
	for k, v := range want {
		got, found, err := p.get(k)
		if err != nil || !found || got != v {
			t.Errorf("GET %s = %q, found=%v, err=%v; want %q", k, got, found, err, v)
		}
	}
	for _, k := range gone {
		if got, found, err := p.get(k); err != nil || found {
			t.Errorf("GET %s = %q, found=%v, err=%v; want 404", k, got, found, err)
		}
	}
	if t.Failed() {
		t.Logf("server log:\n%s", p.output)
	}
}

// TestSIGKILLKeepsAcknowledgedWrites writes 100 keys, kills the server with
// SIGKILL, restarts it on the same data directory and checks every
// acknowledged key. A second round overwrites and deletes keys after the
// first recovery and crashes again, to check that appends after recovery are
// replayed in order too.
func TestSIGKILLKeepsAcknowledgedWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("starts server processes")
	}
	dir := t.TempDir()
	want := make(map[string]string)

	srv := startServer(t, dir)
	for i := range 100 {
		k, v := fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d", i)
		if err := srv.put(k, v); err != nil {
			t.Fatalf("write %d: %v\n%s", i, err, srv.output)
		}
		want[k] = v // acknowledged, so it must survive
	}
	srv.sigkill(t)

	srv = startServer(t, dir)
	srv.checkState(t, want, nil)
	if t.Failed() {
		t.FailNow()
	}

	var gone []string
	for i := range 50 {
		k, v := fmt.Sprintf("key-%03d", i), fmt.Sprintf("updated-%03d", i)
		if err := srv.put(k, v); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	for i := 50; i < 60; i++ {
		k := fmt.Sprintf("key-%03d", i)
		if err := srv.del(k); err != nil {
			t.Fatal(err)
		}
		delete(want, k)
		gone = append(gone, k)
	}
	srv.sigkill(t)

	srv = startServer(t, dir)
	srv.checkState(t, want, gone)
}

// TestSIGKILLDuringConcurrentWrites kills the server while eight clients are
// writing. Every acknowledged write must survive. Writes that were in flight
// may or may not have been saved, but if one was, it must be intact.
func TestSIGKILLDuringConcurrentWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("starts server processes")
	}
	const writers, killAfter = 8, 200
	dir := t.TempDir()
	srv := startServer(t, dir)

	var (
		mu        sync.Mutex
		acked     = make(map[string]string)
		attempted = make(map[string]string)
		ackCount  atomic.Int64
		killed    atomic.Bool
		enough    = make(chan struct{})
		wg        sync.WaitGroup
	)
	for w := range writers {
		wg.Go(func() {
			for i := 0; ; i++ {
				k, v := fmt.Sprintf("w%d-%04d", w, i), fmt.Sprintf("value-%d-%d", w, i)
				mu.Lock()
				attempted[k] = v
				mu.Unlock()
				if err := srv.put(k, v); err != nil {
					if !killed.Load() {
						t.Errorf("write failed before the kill: %v", err)
					}
					return
				}
				mu.Lock()
				acked[k] = v
				mu.Unlock()
				if ackCount.Add(1) == killAfter {
					close(enough)
				}
			}
		})
	}

	select {
	case <-enough:
	case <-time.After(60 * time.Second):
		t.Fatalf("only %d writes acknowledged in 60s:\n%s", ackCount.Load(), srv.output)
	}
	killed.Store(true)
	srv.sigkill(t) // other writes are still in flight
	wg.Wait()

	srv = startServer(t, dir)
	srv.checkState(t, acked, nil)

	survivedUnacked := 0
	for k, v := range attempted {
		if _, ok := acked[k]; ok {
			continue
		}
		got, found, err := srv.get(k)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			survivedUnacked++
			if got != v {
				t.Errorf("in-flight write %s came back as %q, want %q or missing", k, got, v)
			}
		}
	}
	t.Logf("%d acknowledged writes survived; %d of %d in-flight writes were also saved",
		len(acked), survivedUnacked, len(attempted)-len(acked))
}

// TestGracefulShutdown sends SIGTERM and expects a clean exit that keeps the
// data.
func TestGracefulShutdown(t *testing.T) {
	if testing.Short() {
		t.Skip("starts server processes")
	}
	dir := t.TempDir()
	srv := startServer(t, dir)
	if err := srv.put("k", "v"); err != nil {
		t.Fatal(err)
	}
	if err := srv.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	srv.wait(t)
	if !srv.cmd.ProcessState.Success() {
		t.Fatalf("exit after SIGTERM: %v\n%s", srv.cmd.ProcessState, srv.output)
	}
	if !strings.Contains(srv.output.String(), "stopped cleanly") {
		t.Fatalf("no clean-stop log line:\n%s", srv.output)
	}

	srv = startServer(t, dir)
	srv.checkState(t, map[string]string{"k": "v"}, nil)
}

// TestSecondProcessCannotOpenDataDir starts two servers on one data
// directory. The second must refuse to start rather than corrupt the log.
func TestSecondProcessCannotOpenDataDir(t *testing.T) {
	if testing.Short() {
		t.Skip("starts server processes")
	}
	dir := t.TempDir()
	startServer(t, dir)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "--data-dir", dir, "--addr", "127.0.0.1:0")
	cmd.Env = append(os.Environ(), childEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("second server started on a data dir that is in use:\n%s", out)
	}
	if !strings.Contains(string(out), "already open elsewhere") {
		t.Fatalf("second server failed for the wrong reason (%v):\n%s", err, out)
	}
}

// syncBuffer collects log lines from a goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) writeLine(line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b.WriteString(line)
	s.b.WriteByte('\n')
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
