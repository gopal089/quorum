package sim

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

// groupService is a data group of a sharded Quorum: a key-value store that
// serves only some shards, which it gets from other groups and hands over to
// them. The referee, which all groups share, watches what they do.
type groupService struct {
	kvService
	id      shard.GroupID
	referee *shardReferee
}

type groupReplica = untyped[group.Command, group.Result, *group.State]

func (g *groupService) boot(cfg replica.Config) (anyReplica, error) {
	state := group.NewStateWithBugs(cfg.Bugs)
	m, err := replica.NewMachine(cfg, state)
	if err != nil {
		return nil, err
	}
	return groupReplica{m, state}, nil
}

func (g *groupService) describe(cmd any) string {
	c := cmd.(group.Command)
	switch {
	case c.Adopt != nil && c.Adopt.Start:
		return fmt.Sprintf("configuration %d, to start with", c.Adopt.Config.Num)
	case c.Adopt != nil:
		return fmt.Sprintf("configuration %d", c.Adopt.Config.Num)
	case c.Stop != nil:
		return fmt.Sprintf("stop(shard %d)", c.Stop.Shard)
	case c.Drop != nil:
		return fmt.Sprintf("delete(shard %d)", c.Drop.Shard)
	case c.Piece != nil && len(c.Piece.Data) == 0:
		return fmt.Sprintf("the question how much of shard %d is there", c.Piece.Shard)
	case c.Piece != nil:
		p := c.Piece
		return fmt.Sprintf("shard %d, bytes %d-%d of %d", p.Shard, p.Offset+1, p.Offset+uint64(len(p.Data)), p.Total)
	default:
		return describeCommand(c.KV)
	}
}

func (g *groupService) describeEntry(data []byte) string {
	if len(data) == 0 {
		return "a no-op"
	}
	var cmd group.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return fmt.Sprintf("%q", data)
	}
	if cmd.KV.ClientID != 0 {
		return fmt.Sprintf("c%d's %s", cmd.KV.ClientID, describeCommand(cmd.KV))
	}
	return g.describe(cmd)
}

func (g *groupService) describeAnswer(cmd, res any, err error) string {
	c := cmd.(group.Command)
	switch {
	case err != nil:
		return "refused, " + err.Error()
	case c.Piece != nil:
		r := res.(group.Result).Receipt
		switch {
		case r.Done:
			return "all of it is there"
		case r.Config < c.Piece.Config:
			return fmt.Sprintf("not ready, it is still at configuration %d", r.Config)
		default:
			return fmt.Sprintf("ready for byte %d", r.Next+1)
		}
	default:
		return g.kvService.describeAnswer(c.KV, res.(group.Result).KV, nil)
	}
}

// quiet: moving a shard without any data is just as important, but not worth
// reading about.
func (g *groupService) quiet(cmd any) bool {
	c := cmd.(group.Command)
	var id group.MoveID
	switch {
	case c.Stop != nil:
		id = *c.Stop
	case c.Drop != nil:
		id = *c.Drop
	case c.Piece != nil:
		id = c.Piece.MoveID
	default:
		return false
	}
	return isEmpty(g.referee.truth[id.Shard])
}

func (g *groupService) quietEntry(data []byte) bool {
	var cmd group.Command
	return len(data) > 0 && cmd.UnmarshalBinary(data) == nil && g.quiet(cmd)
}

// isAnswer: "wrong group" is an answer: it sends the client elsewhere.
func (*groupService) isAnswer(err error) bool {
	var wrong *group.WrongGroupError
	return errors.As(err, &wrong)
}

func (*groupService) sender(data []byte) (client, seq uint64) {
	var cmd group.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return 0, 0
	}
	return cmd.KV.ClientID, cmd.KV.Seq
}

// check: what a single group sees of the clients' operations proves
// nothing, because a client may do one operation with the help of several
// groups. Sharded checks the operations as a whole.
func (*groupService) check([]clientRecord, time.Duration) checker.Result {
	return checker.Result{Linearizable: true}
}

func (g *groupService) committed(s *Sim, sn *simNode, e raft.Entry) {
	g.referee.committed(g.id, s, sn, e)
}

func (g *groupService) answering(s *Sim, sn *simNode, cmd any, err error) {
	g.referee.answering(g.id, s, sn, cmd.(group.Command), err)
}

func (g *groupService) applied(s *Sim, sn *simNode, _ bool) { g.referee.applied(g.id, s, sn) }

// describeShard names a shard and what it has, such as "shard 63 (k0, k7)".
func describeShard(i int, store *kv.Store) string {
	if isEmpty(store) {
		return fmt.Sprintf("shard %d", i)
	}
	keys := "no keys left"
	if store.Len() > 0 {
		keys = strings.Join(store.Keys(), ", ")
	}
	return fmt.Sprintf("shard %d (%s)", i, keys)
}

// isEmpty reports whether nobody has ever written to a shard.
func isEmpty(store *kv.Store) bool { return store.Len() == 0 && store.Sessions() == 0 }
