package checker

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gopal089/quorum/shard"
)

func join(ids ...shard.GroupID) shard.Command {
	cmd := shard.Command{Op: shard.OpJoin, Groups: make(map[shard.GroupID][]string), ClientID: 1, Seq: 1}
	for _, id := range ids {
		cmd.Groups[id] = []string{fmt.Sprintf("g%d-a", id)}
	}
	return cmd
}

func leave(id shard.GroupID) shard.Command {
	return shard.Command{Op: shard.OpLeave, Group: id, ClientID: 1, Seq: 1}
}

func query(num uint64) shard.Command { return shard.Command{Op: shard.OpQuery, Num: num} }

func finish(id shard.GroupID, num uint64) shard.Command {
	return shard.Command{Op: shard.OpFinish, Group: id, Num: num}
}

// after returns what the controller knows after some changes.
func after(t *testing.T, changes ...shard.Command) *shard.Registry {
	t.Helper()
	r := shard.NewRegistry()
	for _, cmd := range changes {
		if _, err := r.Do(cmd); err != nil {
			t.Fatalf("setup: %v: %v", cmd, err)
		}
	}
	return r
}

// asked is an operation that got the answer of a controller that knows r.
func asked(r *shard.Registry, client int, cmd shard.Command, call, ret int64) ControllerOperation {
	res, err := r.Clone().Do(cmd)
	res.Config = res.Config.Clone()
	return ControllerOperation{Client: client, Command: cmd, Result: res, Err: err, Call: call, Return: ret}
}

func gaveUp(client int, cmd shard.Command, call int64) ControllerOperation {
	return ControllerOperation{Client: client, Command: cmd, Unknown: true, Call: call}
}

func TestCheckController(t *testing.T) {
	none := after(t)
	one := after(t, join(1))
	oneTwo := after(t, join(1), join(2))
	twoLeft := after(t, join(1), join(2), leave(2))
	twoBack := after(t, join(1), join(2), leave(2), join(2))

	safe := after(t, join(1, 2), leave(2), finish(2, 2), finish(1, 1))
	groups := shard.Command{Op: shard.OpGroups}

	swapped := asked(oneTwo, 2, query(shard.Latest), 40, 50)
	owners := &swapped.Result.Config.Shards
	owners[0], owners[63] = owners[63], owners[0]
	if owners[0] == owners[63] {
		t.Fatal("setup: shards 0 and 63 have the same owner")
	}

	for _, tc := range []struct {
		name    string
		history []ControllerOperation
		ok      bool
	}{
		{"empty", nil, true},
		{
			"one client, one at a time",
			[]ControllerOperation{
				asked(none, 0, query(shard.Latest), 0, 1),
				asked(none, 0, join(1), 2, 3),
				asked(one, 0, join(1), 4, 5), // refused: it exists
				asked(one, 0, join(2), 6, 7),
				asked(oneTwo, 0, query(1), 8, 9),
				asked(oneTwo, 0, query(3), 10, 11), // refused: not there yet
				asked(oneTwo, 0, leave(7), 12, 13), // refused: never joined
				asked(oneTwo, 0, leave(2), 14, 15),
				asked(twoLeft, 0, leave(1), 16, 17), // refused: the last one
				asked(twoLeft, 0, query(shard.Latest), 18, 19),
			},
			true,
		},
		{
			// The JOIN was over before the query began, so the query must see it.
			"stale query",
			[]ControllerOperation{
				asked(none, 0, join(1), 0, 10),
				asked(none, 1, query(shard.Latest), 20, 30),
			},
			false,
		},
		{
			"a query during a join may see either configuration",
			[]ControllerOperation{
				asked(none, 0, join(1), 0, 60),
				asked(none, 1, query(shard.Latest), 10, 20),
				asked(one, 2, query(shard.Latest), 30, 40),
			},
			true,
		},
		{
			"two joins at the same time get two numbers",
			[]ControllerOperation{
				asked(none, 0, join(1), 0, 10),
				asked(one, 1, join(2), 0, 10),
				asked(oneTwo, 2, query(shard.Latest), 20, 30),
			},
			true,
		},
		{
			"two groups in one join come together",
			[]ControllerOperation{
				asked(none, 0, join(1, 2), 0, 10),
				asked(after(t, join(1, 2)), 1, query(shard.Latest), 20, 30),
			},
			true,
		},
		{
			// Somebody saw a configuration with only one of the two.
			"two groups in one join come one by one",
			[]ControllerOperation{
				asked(none, 0, join(1, 2), 0, 50),
				asked(one, 1, query(shard.Latest), 20, 30),
			},
			false,
		},
		{
			// Client 0's JOIN is resent and carried out again after client 1 has
			// removed the group: group 2 is back, and nobody asked for that.
			"a retried join carried out twice",
			[]ControllerOperation{
				asked(none, 1, join(1), 0, 1),
				asked(one, 0, join(2), 2, 50),
				asked(oneTwo, 1, leave(2), 10, 20),
				asked(twoBack, 2, query(shard.Latest), 60, 70),
			},
			false,
		},
		{
			// The retry is told that the group exists: its own first try made it.
			"a retried join refused because of itself",
			[]ControllerOperation{
				asked(one, 0, join(1), 0, 50),
				asked(one, 1, query(shard.Latest), 60, 70),
			},
			false,
		},
		{
			"two nodes with different owners for the same configuration",
			[]ControllerOperation{
				asked(none, 0, join(1), 0, 10),
				asked(one, 0, join(2), 20, 30),
				swapped,
			},
			false,
		},
		{
			// The refusal names the newest configuration, and that one was old.
			"a refusal based on an old configuration",
			[]ControllerOperation{
				asked(none, 0, join(1), 0, 10),
				asked(one, 0, join(2), 20, 30),
				asked(one, 1, join(1), 40, 50),
			},
			false,
		},
		{
			"an unknown join that took effect",
			[]ControllerOperation{
				gaveUp(0, join(1), 0),
				asked(one, 1, query(shard.Latest), 20, 30),
			},
			true,
		},
		{
			"an unknown join that took effect late",
			[]ControllerOperation{
				gaveUp(0, join(1), 0),
				asked(none, 1, query(shard.Latest), 20, 30),
				asked(one, 1, query(shard.Latest), 40, 50),
			},
			true,
		},
		{
			"an unknown join cannot take effect twice",
			[]ControllerOperation{
				asked(none, 1, join(1), 0, 1),
				gaveUp(0, join(2), 2),
				asked(oneTwo, 1, leave(2), 20, 30),
				asked(twoLeft, 1, query(shard.Latest), 40, 50),
				asked(twoBack, 1, query(shard.Latest), 60, 70),
			},
			false,
		},
		{
			"a group that has left and is done can be stopped",
			[]ControllerOperation{
				asked(none, 0, join(1, 2), 0, 1),
				asked(after(t, join(1, 2)), 0, leave(2), 2, 3),
				asked(after(t, join(1, 2), leave(2)), 1, finish(2, 2), 4, 5),
				asked(after(t, join(1, 2), leave(2), finish(2, 2)), 1, groups, 6, 7), // group 1 may still need it
				asked(after(t, join(1, 2), leave(2), finish(2, 2)), 2, finish(1, 1), 8, 9),
				asked(safe, 1, groups, 10, 11),
			},
			true,
		},
		{
			// The answer says that group 2 can be stopped, although group 1 had
			// not finished configuration 1 by then.
			"a group is said to be done too early",
			[]ControllerOperation{
				asked(none, 0, join(1, 2), 0, 1),
				asked(after(t, join(1, 2)), 0, leave(2), 2, 3),
				asked(after(t, join(1, 2), leave(2)), 1, finish(2, 2), 4, 5),
				asked(safe, 1, groups, 6, 7),
				asked(after(t, join(1, 2), leave(2), finish(2, 2)), 2, finish(1, 1), 8, 9),
			},
			false,
		},
		{
			"unknown queries say nothing",
			[]ControllerOperation{
				asked(none, 0, join(1), 0, 10),
				gaveUp(1, query(shard.Latest), 5),
			},
			true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := CheckController(tc.history, 0)
			if r.Linearizable != tc.ok || r.TimedOut {
				t.Fatalf("CheckController = %+v, want linearizable = %v", r, tc.ok)
			}
			path := filepath.Join(t.TempDir(), "viz.html")
			if err := r.Visualize(path); err != nil {
				t.Fatal(err)
			}
			if b, err := os.ReadFile(path); err != nil || !strings.Contains(string(b), "<html") {
				t.Fatalf("visualization: %d bytes, %v", len(b), err)
			}
		})
	}
}

// TestLongControllerHistoryIsFast checks a history several times longer
// than the simulator makes, with neighbouring operations overlapping and a
// few whose outcome nobody knows.
func TestLongControllerHistoryIsFast(t *testing.T) {
	single := shard.NewRegistry()
	var ops []ControllerOperation
	now := int64(0)
	for i := range 1000 {
		id := shard.GroupID(1 + i*7%10)
		newest := single.Newest()
		_, there := newest.Groups[id]
		cmd := query(shard.Latest)
		switch i % 5 {
		case 0:
			cmd = shard.Command{Op: shard.OpGroups}
		case 1, 2:
			cmd = join(id)
			if there {
				cmd = leave(id)
			}
		case 3:
			if there {
				cmd = finish(id, newest.Num)
			}
		}
		op := asked(single, i%6, cmd, now, now+5)
		if i%125 >= 123 {
			op = gaveUp(i%6, cmd, now)
		}
		ops = append(ops, op)
		if !cmd.ReadOnly() {
			single.Do(cmd) // some are refused
		}
		now += 2
	}
	start := time.Now()
	r := CheckController(ops, 20*time.Second)
	if n := single.Newest().Num; !r.Linearizable || r.TimedOut || n < 300 {
		t.Fatalf("CheckController = %+v after %d configurations", r, n)
	}
	t.Logf("checked %d operations on %d configurations in %v", r.Operations, single.Newest().Num, time.Since(start).Round(time.Millisecond))
}
