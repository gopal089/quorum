package main

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/server/servertest"
	"github.com/gopal089/quorum/shard"
)

// shardedCLI runs quorum-cli with the shard controller at controllers.
func shardedCLI(t *testing.T, controllers string, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := run(append([]string{"-controllers", controllers, "-timeout", "30s"}, args...), &out, &errOut)
	return out.String() + errOut.String(), err
}

func TestShardedCommands(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2, 3)
	controllers := strings.Join(q.Controller.URLs(), ",")
	urls := func(id shard.GroupID) string { return strings.Join(q.Groups[id].URLs(), ",") }
	spaces, progress := regexp.MustCompile(` +`), regexp.MustCompile(`(?m)^ \d+ shards? left to move\n`)
	check := func(want string, args ...string) {
		t.Helper()
		out, err := shardedCLI(t, controllers, args...)
		if err != nil {
			t.Fatalf("quorum-cli %s: %v", strings.Join(args, " "), err)
		}
		if out = progress.ReplaceAllString(spaces.ReplaceAllString(out, " "), ""); out != want {
			t.Fatalf("quorum-cli %s printed\n%s\nwant\n%s", strings.Join(args, " "), out, want)
		}
	}
	const inPlace, safe = "All shards are in place. Every group has finished configuration %d.\n",
		"Group %[1]d has to hand over its shards now. Keep its nodes running until it is safe to shut them down.\n" +
			"Group %[1]d has handed over everything, and nobody needs it any more. It is SAFE TO SHUT DOWN now.\n"

	check("configuration 0\nThere are no groups yet, so nothing is stored. Add some with: quorum-cli join\n", "query")
	one := fmt.Sprintf("configuration 1\nGROUP SHARDS WHICH NODES\n1 32 0-31 %s\n2 32 32-63 %s\n", urls(1), urls(2))
	check(one+fmt.Sprintf(inPlace, 1), "join", "2="+urls(2), "1="+urls(1))
	check(one+"Every group has finished configuration 1.\n", "query")
	keys := []string{"color", "size", "shape", "taste", "sound", "speed", "weight", "smell"}
	for _, key := range keys {
		check("OK\n", "put", key, "blue")
		check("OK\n", "append", key, " and green")
		check("blue and green\n", "get", key)
	}
	check("OK\n", "delete", "taste")
	if _, err := shardedCLI(t, controllers, "get", "taste"); !errors.Is(err, errNotFound) {
		t.Fatalf("get of a deleted key = %v, want errNotFound", err)
	}
	stillThere := func() {
		t.Helper()
		for _, key := range keys {
			if key != "taste" {
				check("blue and green\n", "get", key)
			}
		}
	}

	check(fmt.Sprintf("configuration 2\nGROUP SHARDS WHICH NODES\n1 22 0-21 %s\n2 21 32-52 %s\n3 21 22-31,53-63 %s\n"+inPlace,
		urls(1), urls(2), urls(3), 2), "join", "3="+urls(3))
	stillThere()
	check(one, "query", "1")
	out, err := shardedCLI(t, controllers, "status")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"shard controller\n", "CONFIG", "\ngroup 1: serves 22 of the 64 shards (configuration 2)\n",
		"\ngroup 2: serves 21 of the 64 shards (configuration 2)\n", "\ngroup 3: serves 21 of the 64 shards (configuration 2)\n",
		"KEYS", "LEADER", "\nEvery group has finished configuration 2.\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("status output has no %q:\n%s", want, out)
		}
	}

	check(fmt.Sprintf("configuration 3\nGROUP SHARDS WHICH NODES\n2 32 0-10,32-52 %s\n3 32 11-31,53-63 %s\n", urls(2), urls(3))+fmt.Sprintf(safe, 1), "leave", "1")
	stillThere()
	if out, err := shardedCLI(t, controllers, "status"); err != nil || !strings.Contains(out, "\ngroup 1: left with configuration 3 and has handed over everything. SAFE TO SHUT DOWN\n") {
		t.Errorf("status after group 1 left: %v\n%s", err, out)
	}
	q.Groups[1].StopNode(1)
	stillThere()
	if out, err := shardedCLI(t, controllers, "status"); err != nil || strings.Contains(out, "group 1") || strings.Contains(out, "DOWN") {
		t.Errorf("status after group 1 was shut down: %v\n%s", err, out)
	}

	// Without waiting, the answer is there at once.
	check(fmt.Sprintf("configuration 4\nGROUP SHARDS WHICH NODES\n2 64 0-63 %s\n"+
		"Group 3 has to hand over its shards now. Keep its nodes running until it is safe to shut them down.\nSee when that is with: quorum-cli status\n", urls(2)),
		"-wait=false", "leave", "3")
	stillThere()
	if _, err := shardedCLI(t, controllers, "leave", "2"); err == nil || !strings.Contains(err.Error(), "the last group cannot leave") {
		t.Errorf("the last group left: %v", err)
	}
}

// TestWaitingInVain adds a group whose nodes stop right after the join, and
// lets another one leave. The command must not wait forever, and has to say
// what is in the way.
func TestWaitingInVain(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2, 3)
	controllers := q.Controller.URL(1)
	run := func(args ...string) (string, error) {
		t.Helper()
		var out bytes.Buffer
		err := run(append([]string{"-controllers", controllers}, args...), &out, &out)
		return out.String(), err
	}
	url := func(id shard.GroupID) string { return fmt.Sprintf("%d=%s", id, q.Groups[id].URL(1)) }
	if out, err := run("-timeout", "30s", "join", url(1), url(2)); err != nil {
		t.Fatalf("join: %v\n%s", err, out)
	}
	if out, err := run("-timeout", "30s", "-wait=false", "join", url(3)); err != nil || strings.Contains(out, "in place") {
		t.Fatalf("join without waiting: %v\n%s", err, out)
	}
	q.Groups[3].StopNode(1)
	// Whether group 3 got some shards before it stopped or not, it cannot
	// finish. (If it was quicker than this test, there is nothing to see.)
	out, err := run("-timeout", "300ms", "leave", "1")
	if err == nil {
		if !strings.Contains(out, "SAFE TO SHUT DOWN") {
			t.Fatalf("leave did not wait: %s", out)
		}
		t.Skip("group 3 had all of its shards before it could be stopped")
	}
	if !strings.Contains(err.Error(), "configuration 3 is made, but nothing has moved for 300ms: group 1 serves ") ||
		!strings.Contains(err.Error(), "still has to hand over ") {
		t.Errorf("leave gave up with %v", err)
	}
	out, err = run("-timeout", "5s", "status")
	if err != nil || !strings.Contains(out, "\ngroup 1: left with configuration 3, but keep it running: it serves ") ||
		!strings.Contains(out, "\ngroup 3: does not answer; as far as it has said, it has finished configuration ") ||
		!strings.Contains(out, "\nShards are still moving: groups 1, 2 and 3 have not finished configuration 3 yet.\n") {
		t.Errorf("status in the meantime: %v\n%s", err, out)
	}
	q.Groups[3].StartNode(1)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		out, err = run("-timeout", "5s", "status")
		if err == nil && strings.Contains(out, "group 1: left with configuration 3 and has handed over everything. SAFE TO SHUT DOWN") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("group 1 is still not safe to shut down: %v\n%s", err, out)
		}
	}
}

// TestDescribeGroup checks what status says about a group in every
// situation.
func TestDescribeGroup(t *testing.T) {
	node := func(serves, leaving, arriving int, config uint64) []client.NodeStatus {
		return []client.NodeStatus{{Err: errors.New("down")}, {ID: 1, Applied: 4, Config: config - 1}, {ID: 2, Applied: 9, Shards: serves, Leaving: leaving, Arriving: arriving, Config: config}}
	}
	for want, g := range map[string]client.GroupStatus{
		"serves 32 of the 64 shards (configuration 3)":                                         {Progress: shard.Progress{Finished: 3}, Nodes: node(32, 0, 0, 3)},
		"serves 20 of the 64 shards, still has to hand over 7, waits for 12 (configuration 4)": {Progress: shard.Progress{Finished: 3}, Nodes: node(20, 7, 12, 4)},
		"has no configuration yet":                                                             {Nodes: []client.NodeStatus{{ID: 1, Applied: 1}}},
		"does not answer; as far as it has said, it has finished configuration 3":              {Progress: shard.Progress{Finished: 3}, Nodes: []client.NodeStatus{{Err: errors.New("down")}}},
		"left with configuration 4, but keep it running: it serves 5 of the 64 shards, still has to hand over 6 (configuration 4)": {
			Progress: shard.Progress{Finished: 3, Left: 4}, Nodes: node(5, 6, 0, 4)},
		"left with configuration 4 and has nothing left, but keep it running: groups 1, 3 and 7 may still need an answer from it": {
			Progress: shard.Progress{Finished: 4, Left: 4, NeededBy: []shard.GroupID{1, 3, 7}}, Nodes: node(0, 0, 0, 4)},
		"left with configuration 4 and has nothing left, but keep it running: group 3 may still need an answer from it": {
			Progress: shard.Progress{Finished: 4, Left: 4, NeededBy: []shard.GroupID{3}}, Nodes: node(0, 0, 0, 4)},
		"left with configuration 4 and has handed over everything. SAFE TO SHUT DOWN": {
			Progress: shard.Progress{Finished: 4, Left: 4, SafeToStop: true}, Nodes: node(0, 0, 0, 4)},
	} {
		if got := describeGroup(g); got != want {
			t.Errorf("%+v:\n got  %s\n want %s", g, got, want)
		}
	}
}

// TestJoinChecksTheNodes mixes up the nodes of a join, or names a group that
// does not run. The shard controller would believe it.
func TestJoinChecksTheNodes(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2)
	plain := servertest.Start(t, 1)
	controllers := q.Controller.URL(1)
	for _, tc := range []struct{ args, want string }{
		{"1=" + q.Groups[2].URL(1) + " 2=" + q.Groups[1].URL(1), q.Groups[2].URL(1) + " is a node of group 2, not of group 1"},
		{"1=" + q.Groups[1].URL(1) + " 2=" + plain.URL(1), plain.URL(1) + " is not a node of a data group"},
		{"1=" + q.Groups[1].URL(1) + "," + controllers, controllers + " is not a node of a data group"},
		{"1=" + q.Groups[1].URL(1) + " 3=http://127.0.0.1:1", "group 3 is not running"},
	} {
		var out bytes.Buffer
		err := run(append([]string{"-controllers", controllers, "-timeout", "1s", "join"}, strings.Fields(tc.args)...), &out, &out)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("join %s = %q, %v; want %q", tc.args, out.String(), err, tc.want)
		}
	}
	if out, err := shardedCLI(t, controllers, "query"); err != nil || !strings.HasPrefix(out, "configuration 0\n") {
		t.Errorf("a join that was refused left %q, %v", out, err)
	}
}

func TestShardedErrors(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2)
	ctl, controllers := q.Controller, q.Controller.URL(1)
	one, two := q.Groups[1].URL(1), q.Groups[2].URL(1)
	if out, err := shardedCLI(t, controllers, "join", "1="+one); err != nil {
		t.Fatalf("join: %q, %v", out, err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"join", "http://a:1"}, "is not a group"},
		{[]string{"join", "2="}, "is not a group"},
		{[]string{"join", "0=http://a:1"}, "is not a group ID"},
		{[]string{"join", "2=http://b:1", "2=http://c:1"}, "listed twice"},
		{[]string{"join", "2=b:1"}, "not an http(s) URL"},
		{[]string{"join", "2=" + two + "," + two}, "listed twice"},
		{[]string{"join", "2=" + one}, one + " is a node of group 1, not of group 2"},
		{[]string{"join", "1=" + one}, "already exists"},
		{[]string{"leave", "2"}, "no such group"},
		{[]string{"leave", "1"}, "the last group cannot leave"},
		{[]string{"leave", "two"}, "is not a group ID"},
		{[]string{"query", "2"}, "no such configuration"},
		{[]string{"query", "newest"}, "is not the number of a configuration"},
		{[]string{"leader"}, "a leader in every cluster"},
	} {
		if out, err := shardedCLI(t, controllers, tc.args...); err == nil || !strings.Contains(err.Error(), tc.want) || out != "" {
			t.Errorf("quorum-cli %q = %q, %v; want an error about %q", tc.args, out, err, tc.want)
		}
	}
	for _, args := range [][]string{{"join"}, {"leave"}, {"leave", "1", "2"}, {"query", "1", "2"}, {"-servers", "http://a:1", "query"}} {
		if _, err := shardedCLI(t, controllers, args...); !errors.Is(err, errUsage) {
			t.Errorf("quorum-cli %q = %v, want a usage error", args, err)
		}
	}
	for _, args := range [][]string{{"put", "k", "v"}, {"status"}, {"query"}} {
		if _, err := shardedCLI(t, "not-a-url", args...); err == nil || !strings.Contains(err.Error(), "not an http(s) URL") {
			t.Errorf("quorum-cli %q with a bad -controllers = %v", args, err)
		}
	}

	ctl.StopNode(1)
	var out bytes.Buffer
	if err := run([]string{"-controllers", controllers, "-timeout", "200ms", "status"}, &out, &out); err == nil || !strings.Contains(out.String(), "DOWN") {
		t.Errorf("status without a controller: %v\n%s", err, &out)
	}
}

// TestWhichCluster checks which of the two flags and two environment
// variables counts.
func TestWhichCluster(t *testing.T) {
	plain := servertest.Start(t, 1)
	plain.Leader()
	ctl := servertest.StartController(t, 1)
	ctl.Leader()
	runCLI := func(args ...string) (string, error) {
		var out bytes.Buffer
		err := run(append([]string{"-timeout", "30s"}, args...), &out, &out)
		return out.String(), err
	}

	for _, cmd := range [][]string{{"join", "1=http://a:1"}, {"leave", "1"}, {"query"}} {
		if _, err := runCLI(append([]string{"-servers", plain.URL(1)}, cmd...)...); err == nil || !strings.Contains(err.Error(), "-controllers") {
			t.Errorf("%s without a controller: %v, want a hint to give one", cmd[0], err)
		}
	}
	t.Setenv("QUORUM_SERVERS", plain.URL(1))
	if out, err := runCLI("put", "k", "plain"); err != nil || out != "OK\n" {
		t.Errorf("put with $QUORUM_SERVERS = %q, %v", out, err)
	}
	t.Setenv("QUORUM_CONTROLLERS", ctl.URL(1))
	if out, err := runCLI("query"); err != nil || !strings.HasPrefix(out, "configuration 0\n") {
		t.Errorf("query with $QUORUM_CONTROLLERS = %q, %v", out, err)
	}
	if out, err := runCLI("status"); err != nil || !strings.HasPrefix(out, "shard controller\n") {
		t.Errorf("status with both variables = %q, %v; want that of the sharded Quorum", out, err)
	}
	if out, err := runCLI("-servers", plain.URL(1), "get", "k"); err != nil || out != "plain\n" {
		t.Errorf("get with -servers = %q, %v; the flag must win over $QUORUM_CONTROLLERS", out, err)
	}
	// The leader of one cluster of a sharded Quorum.
	if out, err := runCLI("-servers", ctl.URL(1), "leader"); err != nil || out != "1\n" {
		t.Errorf("leader of the controller = %q, %v", out, err)
	}
}

func TestShardsOf(t *testing.T) {
	var cfg shard.Config
	for i := range cfg.Shards {
		cfg.Shards[i] = 1
	}
	cfg.Shards[0], cfg.Shards[5], cfg.Shards[6], cfg.Shards[63] = 2, 2, 2, 2
	for id, want := range map[shard.GroupID]string{1: "1-4,7-62", 2: "0,5-6,63", 3: "none"} {
		if got := shardsOf(cfg, id); got != want {
			t.Errorf("shardsOf group %d = %q, want %q", id, got, want)
		}
	}
}
