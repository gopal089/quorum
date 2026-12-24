package main

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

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
	q := servertest.StartSharded(t, 1, 1, 2)
	controllers := strings.Join(q.Controller.URLs(), ",")
	urls := func(id shard.GroupID) string { return strings.Join(q.Groups[id].URLs(), ",") }
	spaces := regexp.MustCompile(` +`)
	check := func(want string, args ...string) {
		t.Helper()
		out, err := shardedCLI(t, controllers, args...)
		if err != nil {
			t.Fatalf("quorum-cli %s: %v", strings.Join(args, " "), err)
		}
		if out = spaces.ReplaceAllString(out, " "); out != want {
			t.Fatalf("quorum-cli %s printed\n%s\nwant\n%s", strings.Join(args, " "), out, want)
		}
	}

	check("configuration 0\nThere are no groups yet, so nothing is stored. Add some with: quorum-cli join\n", "query")
	one := fmt.Sprintf("configuration 1\nGROUP SHARDS WHICH NODES\n1 32 0-31 %s\n2 32 32-63 %s\n", urls(1), urls(2))
	check(one+"Configuration 1 is in use.\n", "join", "2="+urls(2), "1="+urls(1))
	for _, key := range []string{"color", "size", "shape", "taste"} {
		check("OK\n", "put", key, "blue")
		check("OK\n", "append", key, " and green")
		check("blue and green\n", "get", key)
	}
	check("OK\n", "delete", "taste")
	if _, err := shardedCLI(t, controllers, "get", "taste"); !errors.Is(err, errNotFound) {
		t.Fatalf("get of a deleted key = %v, want errNotFound", err)
	}

	const later = "Configuration 1 is in use. Configuration %d is newer, but groups and clients stay on 1: data cannot move between groups yet.\n"
	check(fmt.Sprintf("configuration 2\nGROUP SHARDS WHICH NODES\n1 22 0-21 %s\n2 21 32-52 %s\n3 21 22-31,53-63 http://127.0.0.1:1 http://127.0.0.1:2\n"+later,
		urls(1), urls(2), 2), "join", "3=http://127.0.0.1:1,http://127.0.0.1:2")
	check(one, "query", "1")

	out, err := shardedCLI(t, controllers, "status")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"shard controller\n", "CONFIG", "\ngroup 1: serves 32 of the 64 shards\n", "\ngroup 2: serves 32 of the 64 shards\n",
		"\ngroup 3: serves nothing", "KEYS", "LEADER", "DOWN", "\n" + fmt.Sprintf(later, 2)} {
		if !strings.Contains(out, want) {
			t.Errorf("status output has no %q:\n%s", want, out)
		}
	}

	check(fmt.Sprintf("configuration 3\nGROUP SHARDS WHICH NODES\n2 32 0-10,32-52 %s\n3 32 11-31,53-63 http://127.0.0.1:1 http://127.0.0.1:2\n"+later+
		"So keep the nodes of group 1 running: they still store its 32 shards.\n", urls(2), 3), "leave", "1")
	check("blue and green\n", "get", "color")
	if out, err := shardedCLI(t, controllers, "status"); err != nil || !strings.Contains(out, "\ngroup 1: serves 32 of the 64 shards, although it has left") {
		t.Errorf("status after group 1 left: %v\n%s", err, out)
	}
	check(fmt.Sprintf("configuration 4\nGROUP SHARDS WHICH NODES\n2 64 0-63 %s\n"+later, urls(2), 4), "leave", "3") // it never stored anything
}

// TestJoinChecksTheNodes mixes up the nodes of a join. The shard controller
// would believe it, and then the mistake could not be put right.
func TestJoinChecksTheNodes(t *testing.T) {
	q := servertest.StartSharded(t, 1, 1, 2)
	plain := servertest.Start(t, 1)
	controllers := q.Controller.URL(1)
	for _, tc := range []struct{ args, want string }{
		{"1=" + q.Groups[2].URL(1) + " 2=" + q.Groups[1].URL(1), q.Groups[2].URL(1) + " is a node of group 2, not of group 1"},
		{"1=" + q.Groups[1].URL(1) + " 2=" + plain.URL(1), plain.URL(1) + " is not a node of a data group"},
		{"1=" + q.Groups[1].URL(1) + "," + controllers, controllers + " is not a node of a data group"},
	} {
		if out, err := shardedCLI(t, controllers, append([]string{"join"}, strings.Fields(tc.args)...)...); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("join %s = %q, %v; want %q", tc.args, out, err, tc.want)
		}
	}
	if out, err := shardedCLI(t, controllers, "query"); err != nil || !strings.HasPrefix(out, "configuration 0\n") {
		t.Errorf("a join that was refused left %q, %v", out, err)
	}
}

func TestShardedErrors(t *testing.T) {
	ctl := servertest.StartController(t, 1)
	controllers := ctl.URL(1)
	if out, err := shardedCLI(t, controllers, "join", "1=http://127.0.0.1:1"); err != nil {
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
		{[]string{"join", "2=http://127.0.0.1:2", "3=http://127.0.0.1:2"}, "two groups"},
		{[]string{"join", "2=http://127.0.0.1:1"}, "http://127.0.0.1:1 is in group 1"},
		{[]string{"join", "1=http://127.0.0.1:2"}, "already exists"},
		{[]string{"leave", "2"}, "no such group"},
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
