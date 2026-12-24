package group

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

var _ replica.StateMachine[Command, kv.Result] = (*State)(nil)

// history returns the configurations after some JOINs, one per list of
// groups.
func history(t testing.TB, joins ...[]shard.GroupID) shard.History {
	t.Helper()
	h := shard.NewHistory()
	for i, ids := range joins {
		cmd := shard.Command{Op: shard.OpJoin, Groups: make(map[shard.GroupID][]string), ClientID: 1, Seq: uint64(i + 1)}
		for _, id := range ids {
			cmd.Groups[id] = []string{fmt.Sprintf("http://g%d:1", id)}
		}
		next, err := h.Answer(cmd)
		if err != nil {
			t.Fatal(err)
		}
		h = append(h, next)
	}
	return h
}

func put(key, value string) Command {
	return Command{KV: kv.Command{Op: kv.OpPut, Key: key, Value: []byte(value)}}
}

func appendTo(key, value string, client, seq uint64) Command {
	return Command{KV: kv.Command{Op: kv.OpAppend, Key: key, Value: []byte(value), ClientID: client, Seq: seq}}
}

func get(key string) Command { return Command{KV: kv.Command{Op: kv.OpGet, Key: key}} }

func adopt(id shard.GroupID, cfg shard.Config) Command {
	return Command{Adopt: &Adoption{Group: id, Config: cfg}}
}

// serving returns the state of group id, serving by cfg.
func serving(t testing.TB, id shard.GroupID, cfg shard.Config) *State {
	t.Helper()
	s := NewState()
	mustApply(t, s, adopt(id, cfg))
	return s
}

func mustApply(t testing.TB, s *State, cmd Command) kv.Result {
	t.Helper()
	res, err := s.Apply(cmd)
	if err != nil {
		t.Fatalf("%+v: %v", cmd, err)
	}
	return res
}

// keyOf returns a key whose shard belongs to group id in cfg.
func keyOf(t testing.TB, id shard.GroupID, cfg shard.Config) string {
	t.Helper()
	for i := range 10_000 {
		if key := fmt.Sprintf("key%d", i); cfg.Shards[shard.Of(key)] == id {
			return key
		}
	}
	t.Fatalf("group %d owns no shard in %v", id, cfg)
	return ""
}

func TestServesOnlyItsShards(t *testing.T) {
	cfg := history(t, []shard.GroupID{1, 2, 3})[1]
	groups := []*State{serving(t, 1, cfg), serving(t, 2, cfg), serving(t, 3, cfg)}
	served := make([]int, len(groups))
	for i := range 500 {
		key := fmt.Sprintf("user:%d", i)
		owner := cfg.Shards[shard.Of(key)]
		for g, s := range groups {
			for _, cmd := range []Command{put(key, "v"), appendTo(key, "+", 7, uint64(i+1)), get(key), {KV: kv.Command{Op: kv.OpDelete, Key: key}}} {
				_, applyErr := s.Apply(cmd)
				_, encodeErr := s.Encode(cmd)
				errs := []error{applyErr, encodeErr}
				if cmd.ReadOnly() {
					_, readErr := s.Read(cmd)
					errs = append(errs, readErr)
				}
				for _, err := range errs {
					var wrong *WrongGroupError
					switch {
					case s.ID() == owner && err != nil:
						t.Fatalf("group %d refused %v %s, which it owns: %v", s.ID(), cmd.KV.Op, key, err)
					case s.ID() != owner && !errors.As(err, &wrong):
						t.Fatalf("group %d did not refuse %v %s of group %d: %v", s.ID(), cmd.KV.Op, key, owner, err)
					case s.ID() != owner && (wrong.Owner != owner || wrong.Shard != shard.Of(key) || wrong.Config != 1):
						t.Fatalf("group %d said %+v about shard %d of group %d", s.ID(), wrong, shard.Of(key), owner)
					}
				}
			}
			if s.ID() == owner {
				served[g]++
			}
		}
	}
	for g, n := range served {
		if n < 100 {
			t.Errorf("group %d served %d of 500 keys; the keys are not spread", g+1, n)
		}
		if groups[g].Store().Len() != 0 {
			t.Errorf("group %d has %d keys left after they were all deleted", g+1, groups[g].Store().Len())
		}
	}
}

func TestServesNothingWithoutAConfiguration(t *testing.T) {
	s := NewState()
	if s.ID() != shard.NoGroup || s.Config().Num != 0 || s.ConfigNum() != 0 {
		t.Fatalf("a new state is group %d with %v", s.ID(), s.Config())
	}
	for _, cmd := range []Command{put("k", "v"), get("k")} {
		var wrong *WrongGroupError
		if _, err := s.Apply(cmd); !errors.As(err, &wrong) || wrong.Config != 0 || !strings.Contains(err.Error(), "no configuration yet") {
			t.Errorf("%v before the first configuration: %v", cmd.KV.Op, err)
		}
		// It may still get into the log: the server may just be behind.
		if _, err := s.Encode(cmd); err != nil {
			t.Errorf("%v was kept out of the log: %v", cmd.KV.Op, err)
		}
	}
	if s.Store().Len() != 0 {
		t.Error("a refused PUT was carried out")
	}
}

// TestStaysOnTheFirstConfiguration is the limit of a sharded Quorum that
// cannot move data yet: whatever the controller does later, the group's
// shards stay the ones of its first configuration.
func TestStaysOnTheFirstConfiguration(t *testing.T) {
	h := history(t, []shard.GroupID{1, 2}, []shard.GroupID{3}, []shard.GroupID{4, 5})
	s := serving(t, 1, h[1])
	key := keyOf(t, 1, h[1])
	mustApply(t, s, put(key, "still here"))
	for _, cfg := range h[2:] {
		if _, err := s.Encode(adopt(1, cfg)); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("configuration %d got into the log: %v", cfg.Num, err)
		}
		if _, err := s.Apply(adopt(1, cfg)); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("configuration %d was adopted: %v", cfg.Num, err)
		}
	}
	// Two leaders may both propose the first configuration. The second one
	// changes nothing, not even if it came from a server that was started
	// with another group's ID.
	hash := s.Hash()
	mustApply(t, s, adopt(1, h[1]))
	mustApply(t, s, adopt(2, h[1]))
	if s.Hash() != hash || s.ID() != 1 || s.Config().Num != 1 || s.ConfigNum() != 1 {
		t.Errorf("the group is now group %d with %v", s.ID(), s.Config())
	}
	if res := mustApply(t, s, get(key)); string(res.Value) != "still here" {
		t.Errorf("%s = %+v", key, res)
	}
	// A group that joined later serves nothing: the shards it owns in the
	// newest configuration are still served by their first owners.
	late := serving(t, 3, h[1])
	for i := range 200 {
		if _, err := late.Apply(put(fmt.Sprint(i), "v")); err == nil {
			t.Fatalf("group 3 took a write for shard %d, though it has no shards in configuration 1", shard.Of(fmt.Sprint(i)))
		}
	}
}

// TestRefusalsAreNotRemembered sends the same request, under the same
// number, before and after the group owns the shard. Had the refusal been
// remembered as the request's outcome, the client could never succeed.
func TestRefusalsAreNotRemembered(t *testing.T) {
	cfg := history(t, []shard.GroupID{1, 2})[1]
	key := keyOf(t, 1, cfg)
	s := NewState()
	req := appendTo(key, "once;", 9, 4)
	if _, err := s.Apply(req); err == nil {
		t.Fatal("carried out without a configuration")
	}
	mustApply(t, s, adopt(1, cfg))
	if res := mustApply(t, s, req); res.Duplicate {
		t.Fatal("the refused request counts as carried out")
	}
	if res := mustApply(t, s, req); !res.Duplicate {
		t.Fatal("the request was carried out twice")
	}
	if _, err := s.Apply(appendTo(keyOf(t, 2, cfg), "x", 9, 5)); err == nil {
		t.Fatal("served another group's shard")
	}
	// Request 5 was refused here (and carried out by group 2). To this group
	// the client's latest request is still number 4.
	if res := mustApply(t, s, req); !res.Duplicate {
		t.Fatal("a refused request replaced the client's latest one")
	}
	if res := mustApply(t, s, get(key)); string(res.Value) != "once;" {
		t.Fatalf("%s = %q", key, res.Value)
	}
}

func TestReadLeavesNoTrace(t *testing.T) {
	cfg := history(t, []shard.GroupID{1})[1]
	s := serving(t, 1, cfg)
	mustApply(t, s, put("k", "v"))
	hash := s.Hash()
	cmd := get("k")
	cmd.KV.ClientID, cmd.KV.Seq = 5, 1
	if res, err := s.Read(cmd); err != nil || string(res.Value) != "v" {
		t.Fatalf("Read = %+v, %v", res, err)
	}
	if s.Hash() != hash {
		t.Error("Read changed the state")
	}
	for _, cmd := range []Command{put("k", "w"), adopt(1, cfg)} {
		if _, err := s.Read(cmd); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("Read carried out %+v: %v", cmd, err)
		}
	}
}

func TestPlantedBugServesEverything(t *testing.T) {
	cfg := history(t, []shard.GroupID{1, 2})[1]
	s := NewStateWithBugs(bugs.ServeUnowned)
	mustApply(t, s, adopt(1, cfg))
	if _, err := s.Apply(put(keyOf(t, 2, cfg), "v")); err != nil {
		t.Errorf("planted bug (h) still refused a write: %v", err)
	}
	if _, err := s.Read(get(keyOf(t, 2, cfg))); err != nil {
		t.Errorf("planted bug (h) still refused a read: %v", err)
	}
	if err := s.Restore(s.Snapshot()); err != nil || !s.bugs.Has(bugs.ServeUnowned) {
		t.Errorf("a restart from a snapshot removed the planted bug (%v)", err)
	}
}

// busyState has data, sessions and a saved error.
func busyState(t testing.TB) *State {
	t.Helper()
	cfg := history(t, []shard.GroupID{4, 7})[1]
	s := serving(t, 7, cfg)
	for i := range 40 {
		s.Apply(appendTo(fmt.Sprintf("k%d", i%15), fmt.Sprintf("%d;", i), uint64(1+i%3), uint64(i+1))) // about half are refused
	}
	if s.Store().Len() < 4 || s.Store().Sessions() < 2 {
		t.Fatalf("setup: %d keys, %d sessions", s.Store().Len(), s.Store().Sessions())
	}
	return s
}

func TestSnapshotRestoresTheSameState(t *testing.T) {
	for name, orig := range map[string]*State{"new": NewState(), "busy": busyState(t)} {
		snap := orig.Snapshot()
		if !bytes.Equal(snap, orig.Snapshot()) {
			t.Fatalf("%s: two snapshots of the same state differ", name)
		}
		restored := serving(t, 1, history(t, []shard.GroupID{1})[1])
		mustApply(t, restored, put("old", "gone"))
		if err := restored.Restore(snap); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if restored.Hash() != orig.Hash() || restored.ID() != orig.ID() || !restored.Config().Equal(orig.Config()) {
			t.Fatalf("%s: the restored state is a different one", name)
		}
		for i := range 30 {
			cmd := appendTo(fmt.Sprintf("k%d", i%15), "x", uint64(1+i%3), uint64(i+20)) // some stale, some duplicate, some new
			r1, err1 := orig.Apply(cmd)
			r2, err2 := restored.Apply(cmd)
			if !reflect.DeepEqual(r1, r2) || fmt.Sprint(err1) != fmt.Sprint(err2) {
				t.Fatalf("%s: %+v: the original says %+v, %v; the restored one %+v, %v", name, cmd.KV, r1, err1, r2, err2)
			}
		}
	}
}

func TestHashSeesEveryPart(t *testing.T) {
	h := history(t, []shard.GroupID{1, 2})
	other := history(t, []shard.GroupID{1, 3})
	seen := map[uint64]string{NewState().Hash(): "nothing"}
	for name, s := range map[string]*State{
		"group 1":               serving(t, 1, h[1]),
		"group 2":               serving(t, 2, h[1]),
		"another configuration": serving(t, 1, other[1]),
		"busy":                  busyState(t),
	} {
		if twin, ok := seen[s.Hash()]; ok {
			t.Errorf("%q and %q have the same hash", name, twin)
		}
		seen[s.Hash()] = name
	}
	s := serving(t, 1, h[1])
	before := s.Hash()
	mustApply(t, s, put(keyOf(t, 1, h[1]), "v"))
	if s.Hash() == before {
		t.Error("a write did not change the hash")
	}
}

func TestRestoreRejectsBadSnapshots(t *testing.T) {
	good := busyState(t).Snapshot()
	empty := NewState().Snapshot()
	withID := bytes.Clone(empty)
	withID[4] = 9 // a group ID, but no configuration
	for name, tc := range map[string]struct {
		data []byte
		want string
	}{
		"empty":                {nil, "wrong header"},
		"key-value snapshot":   {kv.NewStore().Snapshot(), "wrong header"},
		"wrong version":        {append([]byte("QSG\x02"), good[4:]...), "wrong header or version"},
		"no group ID":          {good[:4], "group ID"},
		"cut in configuration": {good[:20], "cut short"},
		"cut in the data":      {good[:len(good)-1], "kv: bad snapshot"},
		"extra byte":           {append(bytes.Clone(good), 0), "extra bytes"},
		"ID, no configuration": {withID, "group 9 with configuration 0"},
	} {
		s := busyState(t)
		before := s.Hash()
		if err := s.Restore(tc.data); !errors.Is(err, ErrBadSnapshot) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Restore = %v, want ErrBadSnapshot with %q", name, err, tc.want)
		}
		if s.Hash() != before {
			t.Errorf("%s: a failed Restore changed the state", name)
		}
	}
}

func FuzzRestore(f *testing.F) {
	f.Add(NewState().Snapshot())
	f.Add(busyState(f).Snapshot())
	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewState()
		if err := s.Restore(data); err != nil {
			if !errors.Is(err, ErrBadSnapshot) {
				t.Fatalf("%v does not wrap ErrBadSnapshot", err)
			}
			return
		}
		again := NewState()
		if err := again.Restore(s.Snapshot()); err != nil || again.Hash() != s.Hash() {
			t.Fatalf("the snapshot of a restored state does not restore it: %v", err)
		}
	})
}

// TestPackageIsPure keeps group free of the clock, the network, the disk,
// random numbers and goroutines, like the other state machines.
func TestPackageIsPure(t *testing.T) {
	forbidden := []string{"time", "os", "net", "sync", "math/rand", "crypto/rand", "hash/maphash", "io", "syscall"}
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
					t.Errorf("%s imports %q; group must stay pure", name, path)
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
