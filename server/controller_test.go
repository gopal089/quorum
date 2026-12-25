package server_test

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/server"
	"github.com/gopal089/quorum/server/servertest"
	"github.com/gopal089/quorum/shard"
)

// answer is what a node replied to one HTTP request.
type answer struct {
	code   int
	header http.Header
	body   string
}

func (a answer) config(t *testing.T) shard.Config {
	t.Helper()
	var cfg shard.Config
	if err := json.Unmarshal([]byte(a.body), &cfg); err != nil {
		t.Fatalf("%d %q is not a configuration: %v", a.code, a.body, err)
	}
	return cfg
}

// send sends one HTTP request, without following redirects. ids is the
// client ID and sequence number, or empty.
func send(t *testing.T, method, url, body string, ids ...uint64) answer {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) == 2 {
		req.Header.Set(server.HeaderClientID, fmt.Sprint(ids[0]))
		req.Header.Set(server.HeaderSeq, fmt.Sprint(ids[1]))
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return answer{resp.StatusCode, resp.Header, string(b)}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func groupsJSON(t *testing.T, groups map[shard.GroupID][]string) string {
	t.Helper()
	b, err := json.Marshal(groups)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestControllerAPI(t *testing.T) {
	c := servertest.StartController(t, 1)
	c.Leader()
	url := c.URL(1)

	if a := send(t, "GET", url+"/configs/latest", ""); a.code != 200 || a.config(t).Num != 0 || len(a.config(t).Groups) != 0 {
		t.Fatalf("the newest configuration at first: %+v", a)
	}
	a := send(t, "POST", url+"/groups", `{"1": ["http://a:1", "http://a:2"], "2": ["http://B:1/", " http://b:2/kv?x=y"]}`, 7, 1)
	cfg := a.config(t)
	if a.code != 200 || cfg.Num != 1 || !maps.Equal(cfg.Owned(), map[shard.GroupID]int{1: 32, 2: 32}) {
		t.Fatalf("adding two groups: %d %v", a.code, cfg)
	}
	// Addresses are stored in one form, so that equal servers look equal.
	if got := fmt.Sprint(cfg.Groups[2]); got != "[http://b:1 http://b:2]" {
		t.Errorf("group 2's servers are %s", got)
	}
	if again := send(t, "POST", url+"/groups", `{"1": ["http://a:1", "http://a:2"], "2": ["http://b:1", "http://b:2"]}`, 7, 1); again.code != 200 ||
		again.header.Get(server.HeaderDuplicate) != "true" || !again.config(t).Equal(cfg) {
		t.Errorf("the same request again: %+v, want the same answer, marked as a duplicate", again)
	}

	seq := uint64(1)
	for _, tc := range []struct {
		name, method, path, body string
		code                     int
		want                     string
	}{
		{"a group that is there", "POST", "/groups", `{"3": ["http://c:1"], "1": ["http://d:1"]}`, 409, "already exists: group 1"},
		{"a server of another group", "POST", "/groups", `{"3": ["http://c:1", "http://A:2/"]}`, 409, "http://a:2 is in group 1"},
		{"one server in two groups", "POST", "/groups", `{"3": ["http://c:1"], "4": ["http://C:1/"]}`, 400, `"http://c:1" is listed in two groups, 3 and 4`},
		{"no groups", "POST", "/groups", `{}`, 400, "1 to 64 groups"},
		{"group 0", "POST", "/groups", `{"0": ["http://c:1"]}`, 400, "group ID 0 is reserved"},
		{"no servers", "POST", "/groups", `{"3": []}`, 400, "1 to 99 servers"},
		{"not a URL", "POST", "/groups", `{"3": ["c:1"]}`, 400, `"c:1" is not an http(s) URL`},
		{"not JSON", "POST", "/groups", `3=http://c:1`, 400, "must be JSON"},
		{"a group that is not there", "DELETE", "/groups/9", "", 404, "no such group: group 9"},
		{"a group without a number", "DELETE", "/groups/two", "", 400, "must be a number"},
		{"a configuration of the future", "GET", "/configs/2", "", 404, "asked for 2, the newest is 1"},
		{"a configuration without a number", "GET", "/configs/newest", "", 400, `a number or "latest"`},
		{"an older configuration", "GET", "/configs/0", "", 200, `"num": 0`},
		{"no such page", "GET", "/kv/color", "", 404, "not found"},
		{"progress of a group that never joined", "PUT", "/groups/9/finished/1", "", 404, "no such group: group 9"},
		{"progress in the future", "PUT", "/groups/1/finished/2", "", 404, "group 1 says it has finished 2, the newest is 1"},
		{"progress without a group", "PUT", "/groups/one/finished/1", "", 400, "group's ID must be a number"},
		{"progress without a number", "PUT", "/groups/1/finished/all", "", 400, "configuration must be a number"},
		{"progress of 0", "PUT", "/groups/1/finished/0", "", 400, "needs a group and the configuration"},
		{"how far the groups are", "GET", "/groups", "", 200, `"finished": 0`},
	} {
		seq++
		if a := send(t, tc.method, url+tc.path, tc.body, 7, seq); a.code != tc.code || !strings.Contains(a.body, tc.want) {
			t.Errorf("%s: %d %q, want %d with %q", tc.name, a.code, a.body, tc.code, tc.want)
		}
	}
	if a := send(t, "POST", url+"/groups", `{"3": ["http://c:1"]}`); a.code != 400 || !strings.Contains(a.body, "client ID and a sequence number") {
		t.Errorf("a change without a client ID: %d %q", a.code, a.body)
	}
	half, _ := http.NewRequest("POST", url+"/groups", strings.NewReader(`{"3": ["http://c:1"]}`))
	half.Header.Set(server.HeaderClientID, "7")
	if resp, err := http.DefaultClient.Do(half); err != nil || resp.StatusCode != 400 {
		t.Errorf("a change without a sequence number: %v, %v", resp, err)
	}
	if a := send(t, "DELETE", url+"/groups/1", "", 7, 3); a.code != 409 || !strings.Contains(a.body, "older than") {
		t.Errorf("an old sequence number: %d %q", a.code, a.body)
	}
	if a := send(t, "DELETE", url+"/groups/1", "", 7, seq+1); a.code != 200 || a.config(t).Num != 2 || a.config(t).Owned()[2] != 64 {
		t.Errorf("removing group 1: %d %q", a.code, a.body)
	}
	if a := send(t, "DELETE", url+"/groups/2", "", 7, seq+2); a.code != 409 || !strings.Contains(a.body, "the last group cannot leave") {
		t.Errorf("removing the last group: %d %q", a.code, a.body)
	}

	// The groups report how far they are, and the controller works out when
	// group 1 can be stopped. A report needs no client ID.
	for _, path := range []string{"/groups/1/finished/2", "/groups/1/finished/1", "/groups/2/finished/1"} {
		if a := send(t, "PUT", url+path, ""); a.code != 204 {
			t.Errorf("PUT %s: %d %q", path, a.code, a.body)
		}
	}
	const progress = `{
  "1": {
    "servers": [
      "http://a:1",
      "http://a:2"
    ],
    "finished": 2,
    "left": 2,
    "safe_to_stop": true
  },
  "2": {
    "servers": [
      "http://b:1",
      "http://b:2"
    ],
    "finished": 1,
    "safe_to_stop": false
  }
}
`
	if a := send(t, "GET", url+"/groups", ""); a.code != 200 || a.body != progress {
		t.Errorf("the groups' progress: %d %s\nwant %s", a.code, a.body, progress)
	}

	// Everything is still there after a restart.
	before := c.Node(1).Status()
	c.StopNode(1)
	c.StartNode(1)
	c.Leader()
	waitFor(t, "the configurations to be back", func() bool { return c.Node(1).Status().Config == 2 })
	if after := c.Node(1).Status(); after.StateHash != before.StateHash || after.Group != 0 || after.Keys != 0 {
		t.Errorf("status %+v after a restart, %+v before", after, before)
	}
	if a := send(t, "GET", url+"/configs/1", ""); !a.config(t).Equal(cfg) {
		t.Errorf("configuration 1 after a restart: %s", a.body)
	}
	if a := send(t, "GET", url+"/groups", ""); a.body != progress {
		t.Errorf("the groups' progress after a restart: %s", a.body)
	}
	a = send(t, "GET", url+"/metrics", "")
	for _, want := range []string{"applied to the shard configurations.", "\nquorum_config_number 2\n", "\nquorum_config_groups 1\n"} {
		if !strings.Contains(a.body, want) {
			t.Errorf("the metrics lack %q:\n%s", want, a.body)
		}
	}
}

func TestControllerFollowersRedirect(t *testing.T) {
	c := servertest.StartController(t, 3)
	var follower uint64
	waitFor(t, "a follower to send a JOIN to the leader, and the leader to carry it out", func() bool {
		// On a busy machine the leader can change at any moment. Then this
		// tries again; the request number makes sure there is one JOIN.
		leader := c.Leader()
		follower = leader%3 + 1
		a := send(t, "POST", c.URL(follower)+"/groups", `{"1": ["http://a:1"]}`, 1, 1)
		if a.code != http.StatusTemporaryRedirect || a.header.Get("Location") != c.URL(leader)+"/groups" {
			return false
		}
		return send(t, "POST", a.header.Get("Location"), `{"1": ["http://a:1"]}`, 1, 1).code == 200
	})
	waitFor(t, "the follower to have the configuration", func() bool { return c.Node(follower).Status().Config == 1 })
}
