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

// after returns the history of configurations after some changes.
func after(t *testing.T, changes ...shard.Command) shard.History {
	t.Helper()
	h := shard.NewHistory()
	for _, cmd := range changes {
		next, err := h.Answer(cmd)
		if err != nil {
			t.Fatalf("setup: %v: %v", cmd, err)
		}
		h = append(h, next)
	}
	return h
}

// asked is an operation that got the answer a controller with history h
// would give.
func asked(h shard.History, client int, cmd shard.Command, call, ret int64) ControllerOperation {
	cfg, err := h.Answer(cmd)
	return ControllerOperation{Client: client, Command: cmd, Config: cfg.Clone(), Err: err, Call: call, Return: ret}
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

	swapped := asked(oneTwo, 2, query(shard.Latest), 40, 50)
	swapped.Config.Shards[0], swapped.Config.Shards[63] = swapped.Config.Shards[63], swapped.Config.Shards[0]
	if swapped.Config.Shards[0] == swapped.Config.Shards[63] {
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
	h := shard.NewHistory()
	var ops []ControllerOperation
	now := int64(0)
	for i := range 600 {
		id := shard.GroupID(1 + i*7%10)
		cmd := query(shard.Latest)
		if i%3 != 0 {
			cmd = join(id)
			if _, there := h[len(h)-1].Groups[id]; there {
				cmd = leave(id)
			}
		}
		op := asked(h, i%6, cmd, now, now+5)
		if i%150 == 149 {
			op = gaveUp(i%6, cmd, now)
		}
		ops = append(ops, op)
		if cfg, err := h.Answer(cmd); err == nil && !cmd.ReadOnly() {
			h = append(h, cfg)
		}
		now += 2
	}
	start := time.Now()
	r := CheckController(ops, 20*time.Second)
	if !r.Linearizable || r.TimedOut || len(h) < 300 {
		t.Fatalf("CheckController = %+v after %d configurations", r, len(h))
	}
	t.Logf("checked %d operations on %d configurations in %v", r.Operations, len(h), time.Since(start).Round(time.Millisecond))
}
