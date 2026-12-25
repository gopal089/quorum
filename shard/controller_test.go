package shard

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
)

func mustApply(t testing.TB, c *Controller, cmd Command) Result {
	t.Helper()
	res, err := c.Apply(cmd)
	if err != nil {
		t.Fatalf("%v: %v", cmd, err)
	}
	return res
}

func newest(t testing.TB, c *Controller) Config {
	t.Helper()
	cfg, err := c.Query(Latest)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestControllerNumbersConfigurations(t *testing.T) {
	c := NewController()
	if cfg := newest(t, c); cfg.Num != 0 || len(cfg.Groups) != 0 || cfg.Shards != [Count]GroupID{} {
		t.Fatalf("a new controller starts with %+v, want the empty configuration 0", cfg)
	}
	var made []Config
	for i, cmd := range []Command{join(1, 1, 1), join(2, 1, 2), leave(1, 2, 1), join(1, 3, 3)} {
		res := mustApply(t, c, cmd)
		if res.Config.Num != uint64(i+1) || res.Duplicate {
			t.Fatalf("%v made %v (duplicate %v), want configuration %d", cmd, res.Config, res.Duplicate, i+1)
		}
		made = append(made, res.Config)
	}
	// Every configuration stays readable, and none has changed since.
	for i, want := range made {
		for _, read := range []func(Command) (Result, error){c.Read, c.Apply} {
			if res, err := read(query(uint64(i + 1))); err != nil || !res.Config.Equal(want) {
				t.Errorf("query(%d) = %v, %v; want %v", i+1, res.Config, err, want)
			}
		}
	}
	if cfg := newest(t, c); !cfg.Equal(made[3]) {
		t.Errorf("query(latest) = %v, want %v", cfg, made[3])
	}
	if got, want := newest(t, c).Owned(), (map[GroupID]int{2: 32, 3: 32}); !maps.Equal(got, want) {
		t.Errorf("shards per group %v, want %v", got, want)
	}
	if _, err := c.Read(query(5)); !errors.Is(err, ErrUnknownConfig) {
		t.Errorf("query(5) with 4 configurations: %v, want ErrUnknownConfig", err)
	}
	if _, err := c.Read(join(5, 1, 5)); !errors.Is(err, ErrInvalidCommand) {
		t.Errorf("Read carried out a JOIN: %v", err)
	}
}

func TestControllerRefuses(t *testing.T) {
	c := NewController()
	mustApply(t, c, join(1, 1, 1))
	if _, err := c.Apply(join(2, 1, 1)); !errors.Is(err, ErrGroupExists) {
		t.Errorf("joining group 1 twice: %v, want ErrGroupExists", err)
	}
	if _, err := c.Apply(leave(2, 2, 9)); !errors.Is(err, ErrUnknownGroup) {
		t.Errorf("removing group 9, which never joined: %v, want ErrUnknownGroup", err)
	}
	steal := Command{Op: OpJoin, Groups: map[GroupID][]string{5: servers(5), 6: {"g1-b:7000"}}, ClientID: 3, Seq: 1}
	if _, err := c.Apply(steal); !errors.Is(err, ErrServerInUse) {
		t.Errorf("joining with a server of group 1: %v, want ErrServerInUse", err)
	}
	if _, err := c.Apply(leave(4, 1, 1)); !errors.Is(err, ErrLastGroup) {
		t.Errorf("removing the only group: %v, want ErrLastGroup", err)
	}
	if n := newest(t, c).Num; n != 1 {
		t.Errorf("refused requests made configurations up to %d", n)
	}
}

// TestRetriesAreCarriedOutOnce resends requests after other clients have
// changed the configuration, which is when carrying one out twice shows.
func TestRetriesAreCarriedOutOnce(t *testing.T) {
	c := NewController()
	mustApply(t, c, join(1, 1, 1))
	first := mustApply(t, c, join(1, 2, 2)) // client 1 never hears the answer
	mustApply(t, c, leave(2, 1, 2))         // client 2 removes the group again
	before := newest(t, c)

	// Client 1 retries. Carried out again, this would bring group 2 back.
	again := mustApply(t, c, join(1, 2, 2))
	if !again.Duplicate || !again.Config.Equal(first.Config) {
		t.Errorf("the retried JOIN got %v (duplicate %v), want its first answer, %v", again.Config, again.Duplicate, first.Config)
	}
	if now := newest(t, c); !now.Equal(before) {
		t.Fatalf("a retried JOIN was carried out twice: %v became %v", before, now)
	}

	// A retried LEAVE must not remove a group that has joined again since.
	mustApply(t, c, join(3, 1, 2))
	before = newest(t, c)
	if res := mustApply(t, c, leave(2, 1, 2)); !res.Duplicate || res.Config.Num != 3 {
		t.Errorf("the retried LEAVE got %v (duplicate %v), want configuration 3 again", res.Config, res.Duplicate)
	}
	if now := newest(t, c); !now.Equal(before) {
		t.Fatalf("a retried LEAVE was carried out twice: %v became %v", before, now)
	}

	// A refused request stays refused, even if it would succeed by now.
	_, refused := c.Apply(join(4, 1, 1))
	if !errors.Is(refused, ErrGroupExists) {
		t.Fatal(refused)
	}
	mustApply(t, c, leave(5, 1, 1)) // group 2 is still there
	before = newest(t, c)
	if res, err := c.Apply(join(4, 1, 1)); err == nil || err.Error() != refused.Error() || !res.Duplicate {
		t.Errorf("the retried refusal got %+v, %v; want %v again", res, err, refused)
	}
	if now := newest(t, c); !now.Equal(before) {
		t.Fatal("a refused request was carried out when it was retried")
	}

	// A request older than the client's latest is a mistake of the client.
	if _, err := c.Apply(join(1, 1, 7)); !errors.Is(err, ErrStaleRequest) {
		t.Errorf("request 1 after request 2: %v, want ErrStaleRequest", err)
	}
}

// TestUnstableRebalanceNeedsTwoNodesToSee shows what planted bug (g) does:
// every node's configurations are fine on their own, numbered, even and
// with as few moves as possible, but they are not the same ones. Only
// comparing nodes can catch that.
func TestUnstableRebalanceNeedsTwoNodesToSee(t *testing.T) {
	for _, planted := range []bugs.Set{0, bugs.UnstableRebalance} {
		a, b := NewControllerWithBugs(planted, 1), NewControllerWithBugs(planted, 2)
		for seq, id := range []GroupID{1, 2, 3, 2, 4} {
			cmd := join(1, uint64(seq+1), id)
			if _, there := newest(t, a).Groups[id]; there {
				cmd = leave(1, uint64(seq+1), id)
			}
			for _, c := range []*Controller{a, b} {
				before := newest(t, c)
				if err := CheckChange(before, mustApply(t, c, cmd).Config); err != nil {
					t.Fatalf("bugs %v: %v", planted, err)
				}
			}
		}
		if same := a.Hash() == b.Hash(); same != (planted == 0) {
			t.Errorf("bugs %v: the two nodes have the same state: %v\n%v\n%v", planted, same, newest(t, a), newest(t, b))
		}
		// The bug survives a restart from a snapshot, or it would come and go.
		if err := a.Restore(a.Snapshot()); err != nil || a.bugs != planted || a.node != 1 {
			t.Errorf("Restore changed the planted bugs to %v on node %d (%v)", a.bugs, a.node, err)
		}
	}
}

func TestAnswersShareNoMemory(t *testing.T) {
	c := NewController()
	cmd := join(1, 1, 1)
	res := mustApply(t, c, cmd)
	want := newest(t, c)
	mustApply(t, c, Command{Op: OpGroups}).Groups[1].Servers[0] = "changed"
	cmd.Groups[1][0] = "changed"
	cmd.Groups[9] = servers(9)
	for _, cfg := range []Config{res.Config, newest(t, c), mustApply(t, c, join(1, 1, 1)).Config} {
		cfg.Groups[1][0] = "changed"
		cfg.Groups[2] = servers(2)
		cfg.Shards[0] = 2
	}
	if now := newest(t, c); !now.Equal(want) {
		t.Fatalf("changing an answer changed the controller: %+v", now)
	}
}

// busyController has every kind of saved outcome, and clients whose latest
// request is long past.
func busyController(t testing.TB) *Controller {
	t.Helper()
	c := NewController()
	rng := rand.New(rand.NewPCG(3, 3))
	for i := range 200 {
		client, id := uint64(1+rng.IntN(6))*1_000_003, GroupID(1+rng.IntN(9))
		cmd := join(client, uint64(i+1), id)
		if rng.IntN(2) == 0 {
			cmd = leave(client, uint64(i+1), id)
		}
		c.Apply(cmd) // half of these are refused
		if finished, joined := c.registry.finished[id]; joined && i%3 == 0 {
			mustApply(t, c, finish(id, min(finished+2, newest(t, c).Num)))
		}
	}
	mustApply(t, c, join(50, 1, 500))
	if _, err := c.Apply(join(51, 1, 500)); !errors.Is(err, ErrGroupExists) {
		t.Fatal(err)
	}
	if _, err := c.Apply(leave(52, 1, 501)); !errors.Is(err, ErrUnknownGroup) {
		t.Fatal(err)
	}
	if _, err := c.Apply(steal(53, 1)); !errors.Is(err, ErrServerInUse) {
		t.Fatal(err)
	}
	for i, id := range byID(newest(t, c).Groups) {
		if _, err := c.Apply(leave(54, uint64(i+1), id)); err != nil && !errors.Is(err, ErrLastGroup) {
			t.Fatal(err)
		}
	}
	return c
}

// steal is a JOIN of group 900 with a server of group 500.
func steal(client, seq uint64) Command {
	return Command{Op: OpJoin, Groups: map[GroupID][]string{900: {"new", servers(500)[2]}}, ClientID: client, Seq: seq}
}

func TestSnapshotRestoresTheSameState(t *testing.T) {
	orig := busyController(t)
	snap := orig.Snapshot()
	if !bytes.Equal(snap, orig.Snapshot()) {
		t.Fatal("two snapshots of the same state differ")
	}
	restored := NewController()
	mustApply(t, restored, join(9, 9, 9)) // must be gone afterwards
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if restored.Hash() != orig.Hash() || !bytes.Equal(restored.Snapshot(), snap) {
		t.Fatal("the restored state is a different one")
	}
	for num := range newest(t, orig).Num + 1 {
		a, _ := orig.Query(num)
		if b, err := restored.Query(num); err != nil || !b.Equal(a) {
			t.Fatalf("configuration %d: %v, %v; want %v", num, b, err, a)
		}
	}
	// Both answer every later request the same way, retries included.
	lastLeave := leave(54, orig.sessions[54].seq, 500)
	if _, err := orig.Apply(lastLeave); !errors.Is(err, ErrLastGroup) {
		t.Fatalf("setup: the last request of client 54 ended with %v", err)
	}
	for _, cmd := range []Command{
		join(50, 1, 500),  // a retry of a JOIN that worked
		join(51, 1, 500),  // a retry of a refused JOIN
		leave(52, 1, 501), // a retry of a refused LEAVE
		steal(53, 1),      // a retry of a JOIN refused for its server
		lastLeave,         // a retry of a LEAVE of the last group
		join(51, 2, 500),  // refused again, as a new request
		join(50, 2, 1),    // new
		leave(50, 3, 500), // new
		finish(1, newest(t, orig).Num),
		finish(1, 1<<40),
		{Op: OpGroups},
		join(50, 1, 500), // stale by now
		join(77, 1, 600), // a new client
		query(Latest),
	} {
		r1, err1 := orig.Apply(cmd)
		r2, err2 := restored.Apply(cmd)
		if !r1.Config.Equal(r2.Config) || !reflect.DeepEqual(r1.Groups, r2.Groups) || r1.Duplicate != r2.Duplicate || text(err1) != text(err2) {
			t.Errorf("%v: the original says %+v, %v; the restored one %+v, %v", cmd, r1, err1, r2, err2)
		}
		for _, target := range []error{ErrGroupExists, ErrServerInUse, ErrUnknownGroup, ErrLastGroup, ErrStaleRequest} {
			if errors.Is(err1, target) != errors.Is(err2, target) {
				t.Errorf("%v: errors.Is(%v) differs between %v and %v", cmd, target, err1, err2)
			}
		}
	}
	if restored.Hash() != orig.Hash() {
		t.Fatal("the two states drifted apart after the same commands")
	}
}

func TestResultString(t *testing.T) {
	c := NewController()
	for _, step := range []struct {
		cmd  Command
		want string
	}{
		{Command{Op: OpGroups}, "no groups"},
		{query(Latest), "configuration 0 (no groups)"},
		{join(1, 1, 1, 2), "configuration 1 (shards per group: g1 32, g2 32)"},
		{finish(1, 1), "noted"},
		{leave(1, 2, 2), "configuration 2 (shards per group: g1 64)"},
		{Command{Op: OpGroups}, "g1 finished 1, g2 finished 0 and left with 2"},
		{finish(2, 2), "noted"},
		{Command{Op: OpGroups}, "g1 finished 1, g2 left with 2 and can be stopped"},
	} {
		if got := mustApply(t, c, step.cmd).String(); got != step.want {
			t.Errorf("%v: %q, want %q", step.cmd, got, step.want)
		}
	}
}

func text(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// TestHashSeesEveryPart changes one thing at a time and expects another hash.
func TestHashSeesEveryPart(t *testing.T) {
	seen := map[uint64]string{NewController().Hash(): "nothing"}
	for name, cmds := range map[string][]Command{
		"group 1":              {join(1, 1, 1)},
		"group 2":              {join(1, 1, 2)},
		"another client":       {join(2, 1, 1)},
		"another number":       {join(1, 2, 1)},
		"groups 1 and 2":       {join(1, 1, 1, 2)},
		"other servers":        {{Op: OpJoin, Groups: map[GroupID][]string{1: {"x"}}, ClientID: 1, Seq: 1}},
		"a refused request":    {leave(1, 1, 1)},
		"refused, other group": {leave(1, 1, 2)},
		"the last one left":    {join(1, 1, 1), leave(1, 2, 1)},
		"left again":           {join(1, 1, 1, 2), leave(1, 2, 1)},
		"left and joined":      {join(1, 1, 1, 2), leave(1, 2, 1), join(1, 3, 1)},
		"group 1 has finished": {join(1, 1, 1, 2), finish(1, 1)},
		"group 2 has finished": {join(1, 1, 1, 2), finish(2, 1)},
	} {
		c := NewController()
		for _, cmd := range cmds {
			c.Apply(cmd)
		}
		if other, ok := seen[c.Hash()]; ok {
			t.Errorf("%q and %q have the same hash", name, other)
		}
		seen[c.Hash()] = name
	}
}

func TestRestoreRejectsBadSnapshots(t *testing.T) {
	good := busyController(t).Snapshot()
	header := []byte("QSC\x02")
	owners := func(id byte) []byte { return bytes.Repeat([]byte{id}, Count) }
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	group1 := []byte("\x01\x01\x01a")                   // group 1 with one server, "a"
	one := cat([]byte{1}, owners(1), []byte{1}, group1) // one configuration, with only that group
	none := []byte{0, 0}                                // no configurations, and no group's progress
	for name, tc := range map[string]struct {
		data []byte
		want string
	}{
		"empty":                     {nil, "missing header"},
		"wrong header":              {append([]byte("QKV"), good[3:]...), "wrong header"},
		"wrong version":             {append([]byte("QSC\x01"), good[4:]...), "unknown version 1"},
		"cut short":                 {good[:len(good)-1], "missing"},
		"extra byte":                {append(bytes.Clone(good), 0), "1 unexpected bytes"},
		"huge count":                {cat(header, []byte{0xff, 0xff, 0xff, 0xff, 0x0f}), "too many"},
		"owner that does not exist": {cat(header, []byte{1}, owners(2), []byte{1}, group1, []byte{0}), "shard 0 is owned by group 2"},
		"owners without groups":     {cat(header, []byte{1}, owners(1), []byte{0}, []byte{0}), "there are no groups"},
		"group listed twice":        {cat(header, []byte{1}, owners(1), []byte{2}, group1, group1, []byte{0}), "group 1 is listed twice"},
		"server in two groups":      {cat(header, []byte{1}, owners(1), []byte{2}, group1, []byte("\x02\x01\x01a"), []byte{0}), `server "a" is listed in two groups, 1 and 2`},
		"group without servers":     {cat(header, []byte{1}, owners(1), []byte{1}, []byte{1, 0}, []byte{0}), "got 0"},
		"no group's progress":       {cat(header, one, []byte{0}, []byte{0}), "progress of 0 groups, but 1 have joined"},
		"progress of a stranger":    {cat(header, one, []byte{1, 2, 0}, []byte{0}), "group 2 cannot have finished"},
		"progress in the future":    {cat(header, one, []byte{1, 1, 2}, []byte{0}), "group 1 cannot have finished configuration 2"},
		"client 0":                  {cat(header, none, []byte{1}, []byte{0, 1, 0, 0}), "client 0"},
		"sequence number 0":         {cat(header, none, []byte{1}, []byte{5, 0, 0, 0}), "sequence number 0"},
		"client listed twice":       {cat(header, none, []byte{2}, []byte{5, 1, 0, 0, 5, 1, 0, 0}), "repeated client 5"},
		"refusal cut short":         {cat(header, none, []byte{1}, []byte{5, 1, 3, 0, 1, 4, 'a'}), "server length 4 is too large"},
		"unknown outcome":           {cat(header, none, []byte{1}, []byte{5, 1, 9, 0}), "unknown outcome 9"},
		"answer from the future":    {cat(header, none, []byte{1}, []byte{5, 1, 0, 1}), "does not exist"},
		"refusal from the future":   {cat(header, none, []byte{1}, []byte{5, 1, 1, 1, 1}), "does not exist"},
	} {
		c := busyController(t)
		before := c.Hash()
		if err := c.Restore(tc.data); !errors.Is(err, ErrBadSnapshot) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Restore = %v, want ErrBadSnapshot with %q", name, err, tc.want)
		}
		if c.Hash() != before {
			t.Errorf("%s: a failed Restore changed the state", name)
		}
	}
	// The hand-made pieces above are right except for the one thing wrong
	// with each: put together correctly, they are accepted.
	for _, ok := range [][]byte{
		cat(header, one, []byte{1, 1, 1}, []byte{1}, []byte{5, 1, 0, 1}),
		cat(header, none, []byte{1}, []byte{5, 1, 1, 0, 1}),
	} {
		if err := NewController().Restore(ok); err != nil {
			t.Errorf("a correct hand-made snapshot: %v", err)
		}
	}
}

func FuzzRestore(f *testing.F) {
	f.Add(NewController().Snapshot())
	small := NewController()
	mustApply(f, small, join(1, 1, 1))
	small.Apply(leave(2, 1, 5))
	f.Add(small.Snapshot())
	f.Add(busyController(f).Snapshot())
	f.Fuzz(func(t *testing.T, data []byte) {
		c := NewController()
		if err := c.Restore(data); err != nil {
			if !errors.Is(err, ErrBadSnapshot) {
				t.Fatalf("%v does not wrap ErrBadSnapshot", err)
			}
			return
		}
		again := NewController()
		if err := again.Restore(c.Snapshot()); err != nil || again.Hash() != c.Hash() {
			t.Fatalf("the snapshot of a restored state does not restore it: %v", err)
		}
		mustApply(t, c, Command{Op: OpQuery, Num: Latest})
	})
}

// TestPackageIsPure keeps shard free of the clock, the network, the disk,
// random numbers and goroutines: every node must come to the same result.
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
					t.Errorf("%s imports %q; shard must stay pure", name, path)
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
