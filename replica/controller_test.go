package replica

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/shard"
)

var _ StateMachine[shard.Command, shard.Result] = (*shard.Controller)(nil)

func newController(t *testing.T, cfg Config) (*Machine[shard.Command, shard.Result], *shard.Controller) {
	t.Helper()
	cfg.Raft.ID, cfg.Raft.Peers = 1, []uint64{1}
	cfg.Raft.ElectionTick, cfg.Raft.HeartbeatTick = 10, 1
	cfg.Raft.Rand = rand.New(rand.NewPCG(1, 2))
	state := shard.NewController()
	m, err := NewMachine(cfg, state)
	if err != nil {
		t.Fatal(err)
	}
	return m, state
}

// TestMachineReplicatesTheShardController runs the shard controller on a
// one-node cluster: changes go through the log, a retried one is in the log
// twice but carried out once, queries do not touch the log, and a restart
// from a snapshot brings everything back. (sim/ tests whole clusters.)
func TestMachineReplicatesTheShardController(t *testing.T) {
	m, state := newController(t, Config{SnapshotEvery: 4})
	j := &journal{}
	step := func() OutputOf[shard.Result] {
		t.Helper()
		out, err := m.HandleReady(j, j)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	for m.Status().Role != raft.Leader {
		m.Tick()
		step()
	}
	ticket := Ticket(0)
	ask := func(cmd shard.Command) ResponseOf[shard.Result] {
		t.Helper()
		ticket++
		if r := m.Submit(ticket, cmd); r != nil {
			t.Fatalf("%v was answered before it was committed: %+v", cmd, r)
		}
		out := step()
		if len(out.Responses) != 1 || out.Responses[0].Ticket != ticket {
			t.Fatalf("%v: answers %+v, want one for ticket %d", cmd, out.Responses, ticket)
		}
		return out.Responses[0]
	}
	join := func(seq uint64, id shard.GroupID) shard.Command {
		return shard.Command{Op: shard.OpJoin, Groups: map[shard.GroupID][]string{id: {fmt.Sprintf("g%d-a", id)}}, ClientID: 7, Seq: seq}
	}

	before := m.Status().LastIndex
	if r := ask(join(1, 1)); r.Err != nil || r.Result.Config.Num != 1 {
		t.Fatalf("join(g1): %+v", r)
	}
	if r := ask(join(2, 2)); r.Err != nil || r.Result.Config.Num != 2 {
		t.Fatalf("join(g2): %+v", r)
	}
	if r := ask(join(2, 2)); r.Err != nil || r.Result.Config.Num != 2 || !r.Result.Duplicate {
		t.Fatalf("join(g2) again: %+v, want the first answer", r)
	}
	if got := m.Status().LastIndex - before; got != 3 {
		t.Fatalf("three requests made %d log entries, want 3", got)
	}
	// A refusal is an answer, not a failure of the node.
	if r := ask(join(3, 1)); !errors.Is(r.Err, shard.ErrGroupExists) {
		t.Fatalf("join(g1) while g1 is there: %+v", r)
	}

	last := m.Status().LastIndex
	r := ask(shard.Command{Op: shard.OpQuery, Num: shard.Latest})
	if r.Err != nil || r.Result.Config.Num != 2 || len(r.Result.Config.Groups) != 2 {
		t.Fatalf("query(latest): %+v, want configuration 2 with 2 groups", r)
	}
	if m.Status().LastIndex != last {
		t.Fatal("a query went into the log")
	}
	if r := m.Submit(99, shard.Command{Op: shard.OpJoin}); r == nil || !errors.Is(r.Err, shard.ErrInvalidCommand) {
		t.Fatalf("an invalid command: %+v, want ErrInvalidCommand at once", r)
	}

	// Entry 1 is the no-op, so the snapshot was taken after join(g2) again.
	if len(j.snapshots) != 1 || j.snapshots[0].Index != 4 {
		t.Fatalf("snapshots %+v, want one of entry 4", j.snapshots)
	}
	want := state.Hash()
	m, state = newController(t, Config{Raft: raft.Config{Snapshot: j.snapshots[0],
		HardState: raft.HardState{Term: 1, Vote: 1, Commit: 5}, Entries: j.entries[4:]}})
	step()
	if state.Hash() != want {
		t.Fatal("a restart from the snapshot and the log after it led to another state")
	}
}
