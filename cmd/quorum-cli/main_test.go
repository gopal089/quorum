package main

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/gopal089/quorum/server/servertest"
)

func cli(t *testing.T, servers string, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := run(append([]string{"-servers", servers, "-timeout", "30s"}, args...), &out, &errOut)
	return out.String() + errOut.String(), err
}

func TestCommands(t *testing.T) {
	cluster := servertest.Start(t, 3)
	servers := strings.Join(cluster.URLs(), ",")

	steps := []struct {
		args []string
		want string
	}{
		{[]string{"put", "color", "blue"}, "OK\n"},
		{[]string{"get", "color"}, "blue\n"},
		{[]string{"append", "color", " and green"}, "OK\n"},
		{[]string{"get", "color"}, "blue and green\n"},
		{[]string{"delete", "color"}, "OK\n"},
	}
	for _, st := range steps {
		out, err := cli(t, servers, st.args...)
		if err != nil || out != st.want {
			t.Fatalf("quorum-cli %s = %q, %v; want %q", strings.Join(st.args, " "), out, err, st.want)
		}
	}
	if _, err := cli(t, servers, "get", "color"); !errors.Is(err, errNotFound) {
		t.Fatalf("get of a deleted key = %v, want errNotFound", err)
	}

	leader := cluster.Leader()
	out, err := cli(t, servers, "leader")
	if err != nil || strings.TrimSpace(out) != fmt.Sprint(leader) {
		t.Fatalf("leader = %q, %v; want %d", out, err, leader)
	}

	cluster.StopNode(leader%3 + 1)
	out, err = cli(t, servers, "status")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"NODE", "LEADER", "follower", "DOWN"} {
		if !strings.Contains(out, want) {
			t.Fatalf("status output has no %q:\n%s", want, out)
		}
	}
}

func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"frobnicate"}, {"put", "only-key"}, {"get"}, {"status", "extra"}, {"-bogus"}} {
		if _, err := cli(t, "http://127.0.0.1:1", args...); !errors.Is(err, errUsage) {
			t.Errorf("quorum-cli %q = %v, want a usage error", args, err)
		}
	}
	if out, err := cli(t, "http://127.0.0.1:1", "-help"); err != nil || !strings.Contains(out, "commands:") {
		t.Errorf("-help = %q, %v", out, err)
	}
	if _, err := cli(t, "not-a-url", "status"); err == nil {
		t.Error("a bad -servers value was accepted")
	}
}
