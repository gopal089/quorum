package replica

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
)

// journal records the order of Save, SaveSnapshot and Send calls.
type journal struct {
	calls     []string
	failing   bool
	sent      []raft.Message
	entries   []raft.Entry // everything saved, in order
	snapshots []raft.Snapshot
}

func (j *journal) SaveSnapshot(snap raft.Snapshot) error {
	j.calls = append(j.calls, "snapshot")
	if j.failing {
		return errors.New("disk failed")
	}
	j.snapshots = append(j.snapshots, snap)
	return nil
}

func (j *journal) Save(hs raft.HardState, entries []raft.Entry) error {
	if hs.IsEmpty() && len(entries) == 0 {
		return nil
	}
	j.calls = append(j.calls, "save")
	if j.failing {
		return errors.New("disk failed")
	}
	j.entries = append(j.entries, entries...)
	return nil
}

func (j *journal) Send(msgs []raft.Message) {
	if len(msgs) > 0 {
		j.calls = append(j.calls, "send")
		j.sent = append(j.sent, msgs...)
	}
}

func newReplica(t *testing.T, peers []uint64, b bugs.Set) *Replica {
	t.Helper()
	r, err := New(Config{Raft: raft.Config{ID: 1, Peers: peers, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(1, 2))}, Bugs: b})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// leaderAlone returns a one-node replica that has elected itself.
func leaderAlone(t *testing.T, b bugs.Set) (*Replica, *journal) {
	t.Helper()
	r := newReplica(t, []uint64{1}, b)
	j := &journal{}
	for r.Status().Role != raft.Leader {
		r.Tick()
		mustHandle(t, r, j)
	}
	return r, j
}

func mustHandle(t *testing.T, r *Replica, j *journal) Output {
	t.Helper()
	out, err := r.HandleReady(j, j)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestFollowerRefusesRequests: a follower sends every request to the leader,
// even one that it would refuse, because its own state may be far behind.
func TestFollowerRefusesRequests(t *testing.T) {
	r := newReplica(t, []uint64{1, 2, 3}, 0)
	for _, cmd := range []kv.Command{{Op: kv.OpPut, Key: "k", Value: []byte("v")}, {Op: kv.OpPut}} {
		resp := r.Submit(7, cmd)
		var nl *NotLeaderError
		if resp == nil || resp.Ticket != 7 || !errors.As(resp.Err, &nl) || nl.Leader != raft.None {
			t.Fatalf("Submit(%+v) on a follower = %+v, want a NotLeaderError at once", cmd, resp)
		}
	}
}

func TestInvalidCommandIsAnsweredAtOnce(t *testing.T) {
	r, _ := leaderAlone(t, 0)
	if resp := r.Submit(1, kv.Command{Op: kv.OpPut}); resp == nil || !errors.Is(resp.Err, kv.ErrInvalidCommand) {
		t.Fatalf("Submit with an empty key = %+v, want ErrInvalidCommand", resp)
	}
}

func TestRequestsAreAnsweredWhenApplied(t *testing.T) {
	r, j := leaderAlone(t, 0)
	if resp := r.Submit(1, kv.Command{Op: kv.OpPut, Key: "k", Value: []byte("v"), ClientID: 5, Seq: 1}); resp != nil {
		t.Fatalf("PUT answered before it was in the log: %+v", resp)
	}
	if resp := r.Submit(2, kv.Command{Op: kv.OpGet, Key: "k", ClientID: 5, Seq: 2}); resp != nil {
		t.Fatalf("GET answered before it was in the log: %+v", resp)
	}
	if r.Pending() != 2 {
		t.Fatalf("Pending() = %d, want 2", r.Pending())
	}
	out := mustHandle(t, r, j)
	if len(out.Responses) != 2 || out.Responses[0].Ticket != 1 || out.Responses[1].Ticket != 2 {
		t.Fatalf("responses = %+v, want tickets 1 then 2", out.Responses)
	}
	if got := out.Responses[1].Result; !got.Found || string(got.Value) != "v" {
		t.Fatalf("GET result = %+v, want v", got)
	}
	// The GET was answered with ReadIndex: only the PUT went into the log.
	if len(out.Applied) != 1 || r.Pending() != 0 {
		t.Fatalf("applied %d entries, %d still pending; want 1 and 0", len(out.Applied), r.Pending())
	}
}

func TestSaveComesBeforeSend(t *testing.T) {
	for _, tc := range []struct {
		bugs bugs.Set
		want []string
	}{
		{0, []string{"save", "send"}},
		{bugs.SendBeforePersist, []string{"send", "save"}}, // planted bug (d)
	} {
		r := newReplica(t, []uint64{1, 2, 3}, tc.bugs)
		j := &journal{}
		for r.Status().Role != raft.Candidate {
			r.Tick()
		}
		mustHandle(t, r, j) // the vote for itself, and the vote requests
		if !slices.Equal(j.calls, tc.want) {
			t.Fatalf("bugs=%v: calls %v, want %v", tc.bugs, j.calls, tc.want)
		}
	}
}

func TestFailedSaveSendsNothing(t *testing.T) {
	r := newReplica(t, []uint64{1, 2, 3}, 0)
	j := &journal{failing: true}
	for r.Status().Role != raft.Candidate {
		r.Tick()
	}
	if _, err := r.HandleReady(j, j); err == nil {
		t.Fatal("HandleReady ignored a failed save")
	}
	if len(j.sent) != 0 {
		t.Fatalf("sent %v although the save failed", j.sent)
	}
}

func TestHowReadsAreAnswered(t *testing.T) {
	for _, tc := range []struct {
		name       string
		bugs       bugs.Set
		logReads   bool
		answeredAt string // "now" (from memory), "ready" (next HandleReady)
		newEntry   bool   // the GET added a log entry
	}{
		{"ReadIndex", 0, false, "ready", false},
		{"log reads", 0, true, "ready", true},
		{"planted bug (e)", bugs.StaleRead, false, "now", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := New(Config{Raft: raft.Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1,
				Rand: rand.New(rand.NewPCG(1, 2))}, Bugs: tc.bugs, LogReads: tc.logReads})
			if err != nil {
				t.Fatal(err)
			}
			j := &journal{}
			for r.Status().Role != raft.Leader {
				r.Tick()
				mustHandle(t, r, j)
			}
			r.Submit(1, kv.Command{Op: kv.OpPut, Key: "k", Value: []byte("v")})
			mustHandle(t, r, j)
			last := r.Status().LastIndex
			got := "ready"
			resp := r.Submit(2, kv.Command{Op: kv.OpGet, Key: "k"})
			if resp != nil {
				got = "now"
			} else {
				out := mustHandle(t, r, j)
				if len(out.Responses) != 1 {
					t.Fatalf("responses %+v", out.Responses)
				}
				resp = &out.Responses[0]
			}
			if got != tc.answeredAt || resp.Err != nil || string(resp.Result.Value) != "v" {
				t.Fatalf("GET answered %s with %+v, want %s with v", got, resp, tc.answeredAt)
			}
			if added := r.Status().LastIndex > last; added != tc.newEntry {
				t.Fatalf("GET added a log entry: %v, want %v", added, tc.newEntry)
			}
		})
	}
}

// TestUnconfirmedReadsAreDroppedWithLeadership: a leader that has not yet
// confirmed a read's point when it loses leadership must not answer it.
func TestUnconfirmedReadsAreDroppedWithLeadership(t *testing.T) {
	r := newReplica(t, []uint64{1, 2, 3}, 0)
	j := &journal{}
	for r.Status().Role != raft.Candidate {
		r.Tick()
	}
	mustHandle(t, r, j)
	term := r.Status().Term
	if err := r.Step(raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: term, VoteGranted: true}); err != nil {
		t.Fatal(err)
	}
	mustHandle(t, r, j)
	if err := r.Step(raft.Message{Type: raft.MsgAppResp, From: 2, To: 1, Term: term, Success: true, Index: 1}); err != nil {
		t.Fatal(err)
	}
	mustHandle(t, r, j) // the no-op commits
	if resp := r.Submit(5, kv.Command{Op: kv.OpGet, Key: "k"}); resp != nil {
		t.Fatalf("GET answered at once: %+v", resp)
	}
	if out := mustHandle(t, r, j); len(out.Responses) != 0 {
		t.Fatalf("GET answered before a majority confirmed the read point: %+v", out.Responses)
	}
	if err := r.Step(raft.Message{Type: raft.MsgApp, From: 3, To: 1, Term: term + 1}); err != nil {
		t.Fatal(err)
	}
	out := mustHandle(t, r, j)
	if len(out.Responses) != 1 || out.Responses[0].Ticket != 5 || !errors.Is(out.Responses[0].Err, ErrProposalDropped) {
		t.Fatalf("responses %+v, want the GET dropped", out.Responses)
	}
}

func TestLosingLeadershipDropsWaitingRequests(t *testing.T) {
	r := newReplica(t, []uint64{1, 2, 3}, 0)
	j := &journal{}
	for r.Status().Role != raft.Candidate {
		r.Tick()
	}
	mustHandle(t, r, j)
	term := r.Status().Term
	if err := r.Step(raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: term, VoteGranted: true}); err != nil {
		t.Fatal(err)
	}
	mustHandle(t, r, j)
	if r.Status().Role != raft.Leader {
		t.Fatal("setup: not leader")
	}
	r.Submit(1, kv.Command{Op: kv.OpPut, Key: "k", Value: []byte("v")})
	mustHandle(t, r, j)

	// A leader of a newer term shows up: our entry may never commit.
	if err := r.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: term + 1}); err != nil {
		t.Fatal(err)
	}
	out := mustHandle(t, r, j)
	if len(out.Responses) != 1 || !errors.Is(out.Responses[0].Err, ErrProposalDropped) {
		t.Fatalf("responses = %+v, want the request dropped", out.Responses)
	}
	if r.Pending() != 0 {
		t.Fatalf("%d requests still waiting", r.Pending())
	}
}

func TestDropAll(t *testing.T) {
	r, _ := leaderAlone(t, 0)
	r.Submit(1, kv.Command{Op: kv.OpPut, Key: "a", Value: []byte("1")})
	r.Submit(2, kv.Command{Op: kv.OpPut, Key: "b", Value: []byte("2")})
	closed := errors.New("closed")
	out := r.DropAll(closed)
	if len(out) != 2 || out[0].Ticket != 1 || !errors.Is(out[1].Err, closed) || r.Pending() != 0 {
		t.Fatalf("DropAll = %+v", out)
	}
}

func TestSnapshotsAreTakenAndRestored(t *testing.T) {
	r, err := New(Config{Raft: raft.Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(1, 2))}, SnapshotEvery: 5})
	if err != nil {
		t.Fatal(err)
	}
	j := &journal{}
	for r.Status().Role != raft.Leader {
		r.Tick()
		mustHandle(t, r, j)
	}
	var taken []uint64
	for i := range 12 {
		r.Submit(Ticket(i+1), kv.Command{Op: kv.OpPut, Key: "k", Value: []byte(strconv.Itoa(i)), ClientID: 9, Seq: uint64(i + 1)})
		if out := mustHandle(t, r, j); !out.Taken.IsEmpty() {
			taken = append(taken, out.Taken.Index)
		}
	}
	// Entry 1 is the no-op; then one entry per PUT. A snapshot every 5.
	if !slices.Equal(taken, []uint64{5, 10}) {
		t.Fatalf("snapshots taken at %v, want [5 10]", taken)
	}
	st := r.Status()
	if st.SnapshotIndex != 10 || st.LastIndex != 13 || len(j.snapshots) != 2 {
		t.Fatalf("status %+v, %d snapshots saved", st, len(j.snapshots))
	}

	// A new replica restarts from the last snapshot plus the entries after it.
	snap := j.snapshots[1]
	r2, err := New(Config{Raft: raft.Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(1, 2)), Snapshot: snap, HardState: raft.HardState{Term: st.Term, Vote: 1, Commit: 10},
		Entries: []raft.Entry{}}})
	if err != nil {
		t.Fatal(err)
	}
	if r2.Status().Applied != 10 {
		t.Fatalf("restarted replica has applied %d, want 10 (the snapshot)", r2.Status().Applied)
	}
	want := kv.NewStore()
	for i := range 9 {
		if _, err := want.Apply(kv.Command{Op: kv.OpPut, Key: "k", Value: []byte(strconv.Itoa(i)), ClientID: 9, Seq: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	if r2.Store().Hash() != want.Hash() {
		t.Fatal("the store restored from the snapshot differs from one that applied entries 1-10")
	}
	if _, err := New(Config{Raft: raft.Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1,
		Rand: rand.New(rand.NewPCG(1, 2)), Snapshot: raft.Snapshot{Index: 3, Term: 1, Data: []byte("junk")}}}); err == nil {
		t.Fatal("New accepted a snapshot whose data is not a store snapshot")
	}
}

func TestSnapshotFromLeaderIsSavedFirstAndRestored(t *testing.T) {
	leaderStore := kv.NewStore()
	if _, err := leaderStore.Apply(kv.Command{Op: kv.OpPut, Key: "k", Value: []byte("from the leader")}); err != nil {
		t.Fatal(err)
	}
	r := newReplica(t, []uint64{1, 2, 3}, 0)
	j := &journal{}
	snap := raft.Snapshot{Index: 20, Term: 2, Data: leaderStore.Snapshot()}
	if err := r.Step(raft.Message{Type: raft.MsgSnap, From: 2, To: 1, Term: 2, Snapshot: snap}); err != nil {
		t.Fatal(err)
	}
	out := mustHandle(t, r, j)
	if !slices.Equal(j.calls, []string{"snapshot", "save", "send"}) {
		t.Fatalf("calls %v, want the snapshot saved before the state, and both before sending", j.calls)
	}
	if out.Installed.Index != 20 || r.Store().Hash() != leaderStore.Hash() {
		t.Fatalf("installed %+v; store matches the leader's: %v", out.Installed, r.Store().Hash() == leaderStore.Hash())
	}
	if r.Status().Applied != 20 {
		t.Fatalf("applied = %d, want 20", r.Status().Applied)
	}
}

// TestPackageIsPure keeps replica free of the clock, the network, the disk
// and goroutines, so the simulator can run it deterministically.
func TestPackageIsPure(t *testing.T) {
	forbidden := []string{"time", "os", "net", "sync", "math/rand", "crypto/rand", "io", "syscall"}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			for _, bad := range forbidden {
				if path == bad || strings.HasPrefix(path, bad+"/") {
					t.Errorf("%s imports %q; replica must stay pure", name, path)
				}
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if g, ok := n.(*ast.GoStmt); ok {
				t.Errorf("%s: goroutine started at %v", name, fset.Position(g.Pos()))
			}
			return true
		})
	}
}
