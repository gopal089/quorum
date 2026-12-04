package server

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/storage"
)

func mustOpen(t *testing.T, dir string) *Server {
	t.Helper()
	s, err := Open(Config{DataDir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mustClose(t *testing.T, s *Server) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// checkState fails unless every key in want has its value and every key in
// gone is missing.
func checkState(t *testing.T, s *Server, want map[string]string, gone ...string) {
	t.Helper()
	for k, v := range want {
		got, found, err := s.Get(k)
		if err != nil || !found || string(got) != v {
			t.Errorf("Get(%q) = %q, %v, %v; want %q, true, nil", k, got, found, err, v)
		}
	}
	for _, k := range gone {
		if got, found, err := s.Get(k); err != nil || found {
			t.Errorf("Get(%q) = %q, %v, %v; want the key to be missing", k, got, found, err)
		}
	}
}

func TestWritesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	for _, step := range []func() error{
		func() error { return s.Put("color", []byte("blue")) },
		func() error { return s.Put("size", []byte("large")) },
		func() error { return s.Put("color", []byte("green")) }, // overwrite
		func() error { return s.Delete("size") },
		func() error { return s.Delete("never-existed") },
		func() error { return s.Put("blank", nil) }, // empty value
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]string{"color": "green", "blank": ""}
	checkState(t, s, want, "size", "never-existed")
	mustClose(t, s)

	// Replay must rebuild exactly the same state, in the same order.
	s = mustOpen(t, dir)
	checkState(t, s, want, "size", "never-existed")
}

func TestOpenCreatesMissingDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b", "data")
	s := mustOpen(t, dir)
	if err := s.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, WALFileName)); err != nil {
		t.Fatalf("WAL file not created: %v", err)
	}
}

func TestOpenRequiresDataDir(t *testing.T) {
	if _, err := Open(Config{}); err == nil {
		t.Fatal("Open with empty DataDir succeeded")
	}
}

func TestReplayIgnoresTornTail(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	for i := range 3 {
		if err := s.Put(fmt.Sprintf("k%d", i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	mustClose(t, s)

	// Simulate a crash in the middle of writing a fourth record.
	f, err := os.OpenFile(filepath.Join(dir, WALFileName), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{20, 0, 0, 0, 0xde, 0xad}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	s = mustOpen(t, dir)
	want := map[string]string{"k0": "v0", "k1": "v1", "k2": "v2"}
	checkState(t, s, want)

	// Writes after recovery must also survive the next restart.
	if err := s.Put("k3", []byte("v3")); err != nil {
		t.Fatal(err)
	}
	mustClose(t, s)
	want["k3"] = "v3"
	checkState(t, mustOpen(t, dir), want)
}

func TestOpenFailsOnUndecodableRecord(t *testing.T) {
	dir := t.TempDir()
	// A record with a valid checksum that is not a command: a bug or a log
	// from another program. The server must refuse to guess.
	w, err := storage.Open(filepath.Join(dir, WALFileName))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadAll(); err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("not a command")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	s, err := Open(Config{DataDir: dir})
	if err == nil {
		s.Close()
		t.Fatal("Open succeeded on a log with an undecodable record")
	}
	if !errors.Is(err, kv.ErrInvalidCommand) || !strings.Contains(err.Error(), "record 0") {
		t.Fatalf("Open error = %v, want ErrInvalidCommand naming record 0", err)
	}
}

func TestSecondServerOnSameDataDirFails(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("WAL locking is only checked on Linux and macOS")
	}
	dir := t.TempDir()
	mustOpen(t, dir)
	if s, err := Open(Config{DataDir: dir}); !errors.Is(err, storage.ErrLocked) {
		if s != nil {
			s.Close()
		}
		t.Fatalf("second Open = %v, want storage.ErrLocked", err)
	}
}

func TestInvalidWritesAreRejectedAndNotLogged(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	for name, err := range map[string]error{
		"empty key":    s.Put("", []byte("v")),
		"long key":     s.Put(strings.Repeat("k", kv.MaxKeySize+1), nil),
		"large value":  s.Put("k", make([]byte, kv.MaxValueSize+1)),
		"delete empty": s.Delete(""),
	} {
		if !errors.Is(err, kv.ErrInvalidCommand) {
			t.Errorf("%s: error = %v, want kv.ErrInvalidCommand", name, err)
		}
	}
	info, err := os.Stat(filepath.Join(dir, WALFileName))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("rejected writes left %d bytes in the WAL", info.Size())
	}
}

func TestWritesAfterCloseFail(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	if err := s.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	mustClose(t, s)
	if err := s.Put("k2", []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close = %v, want ErrClosed", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	// Reads are served from memory and keep working.
	checkState(t, s, map[string]string{"k": "v"})
}

func TestConcurrentWritesAndReads(t *testing.T) {
	const writers, perWriter = 8, 20
	dir := t.TempDir()
	s := mustOpen(t, dir)

	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			for i := range perWriter {
				k := fmt.Sprintf("w%d-%d", g, i)
				if err := s.Put(k, []byte(k)); err != nil {
					t.Error(err)
					return
				}
				if v, found, err := s.Get(k); err != nil || !found || string(v) != k {
					t.Errorf("Get(%q) right after Put = %q, %v, %v", k, v, found, err)
					return
				}
			}
		})
	}
	wg.Wait()
	mustClose(t, s)

	want := make(map[string]string)
	for g := range writers {
		for i := range perWriter {
			k := fmt.Sprintf("w%d-%d", g, i)
			want[k] = k
		}
	}
	checkState(t, mustOpen(t, dir), want)
}

func TestHTTPAPI(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	h := s.Handler()

	type step struct {
		method, path, body string
		wantStatus         int
		wantBody           string // checked when not empty
	}
	steps := []step{
		{"GET", "/healthz", "", 200, "ok\n"},
		{"GET", "/kv/color", "", 404, "key not found\n"},
		{"PUT", "/kv/color", "blue", 204, ""},
		{"GET", "/kv/color", "", 200, "blue"},
		{"HEAD", "/kv/color", "", 200, ""},
		{"PUT", "/kv/color", "green", 204, ""},
		{"GET", "/kv/color", "", 200, "green"},
		{"DELETE", "/kv/color", "", 204, ""},
		{"GET", "/kv/color", "", 404, ""},
		{"DELETE", "/kv/color", "", 204, ""}, // deleting a missing key is fine
		{"PUT", "/kv/users/42/name", "Ada", 204, ""},
		{"GET", "/kv/users/42/name", "", 200, "Ada"},
		{"PUT", "/kv/hello%20world", "spaces", 204, ""},
		{"GET", "/kv/hello%20world", "", 200, "spaces"},
		{"PUT", "/kv/blank", "", 204, ""},
		{"GET", "/kv/blank", "", 200, ""},
		{"PUT", "/kv/", "no key", 400, ""},
		{"PUT", "/kv/" + strings.Repeat("k", kv.MaxKeySize+1), "v", 400, ""},
		{"PUT", "/kv/big", strings.Repeat("v", kv.MaxValueSize+1), 413, ""},
		{"GET", "/kv/big", "", 404, ""},
		{"POST", "/kv/color", "blue", 405, ""},
	}
	for _, st := range steps {
		req := httptest.NewRequest(st.method, st.path, strings.NewReader(st.body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		res := rec.Result()
		body, _ := io.ReadAll(res.Body)
		name := st.method + " " + st.path[:min(len(st.path), 40)]
		if res.StatusCode != st.wantStatus {
			t.Errorf("%s: status %d, want %d (body %q)", name, res.StatusCode, st.wantStatus, body)
			continue
		}
		if st.wantBody != "" && string(body) != st.wantBody {
			t.Errorf("%s: body %q, want %q", name, body, st.wantBody)
		}
		if st.method == "GET" && strings.HasPrefix(st.path, "/kv/") && res.StatusCode == http.StatusOK {
			if ct := res.Header.Get("Content-Type"); ct != "application/octet-stream" {
				t.Errorf("%s: Content-Type %q, want application/octet-stream", name, ct)
			}
		}
	}
}

func TestHTTPWriteAfterCloseIs503(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	mustClose(t, s)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest("PUT", "/kv/k", strings.NewReader("v")))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("PUT after Close: status %d, want 503", rec.Code)
	}
}
