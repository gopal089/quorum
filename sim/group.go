package sim

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/replica"
	"github.com/gopal089/quorum/shard"
)

// groupService is a data group of a sharded Quorum: a key-value store that
// serves only the shards its group owns.
//
// It is also the referee for what is special about a data group (the
// ShardOwnership property): every node must go by the configuration in use,
// exactly as the shard controller made it, and must hold no key of a shard
// that this configuration gives to another group.
type groupService struct {
	kvService
	id shard.GroupID
	// official returns the configuration in use as the shard controller made
	// it, or false if there is none yet.
	official func() (shard.Config, bool)

	checked  map[uint64]bool // nodes whose configuration was looked at since they last got one
	serving  bool            // a node has gone by the configuration
	reported map[string]bool // keys that were found in the wrong group
}

type groupReplica = untyped[group.Command, group.Result, *group.State]

func newGroupService(id shard.GroupID, official func() (shard.Config, bool)) *groupService {
	return &groupService{id: id, official: official, checked: make(map[uint64]bool), reported: make(map[string]bool)}
}

func (g *groupService) boot(cfg replica.Config) (anyReplica, error) {
	state := group.NewStateWithBugs(cfg.Bugs)
	m, err := replica.NewMachine(cfg, state)
	if err != nil {
		return nil, err
	}
	g.checked[cfg.Raft.ID] = false
	return groupReplica{m, state}, nil
}

func (g *groupService) describe(cmd any) string {
	c := cmd.(group.Command)
	if c.Adopt != nil {
		return fmt.Sprintf("configuration %d", c.Adopt.Config.Num)
	}
	return describeCommand(c.KV)
}

func (g *groupService) describeEntry(data []byte) string {
	if len(data) == 0 {
		return "a no-op"
	}
	var cmd group.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return fmt.Sprintf("%q", data)
	}
	if cmd.Adopt != nil {
		return g.describe(cmd)
	}
	return fmt.Sprintf("c%d's %s", cmd.KV.ClientID, describeCommand(cmd.KV))
}

func (g *groupService) describeAnswer(cmd, res any, err error) string {
	if err != nil {
		return "refused, " + strings.TrimPrefix(err.Error(), "shard: ")
	}
	return g.kvService.describeAnswer(cmd.(group.Command).KV, res.(group.Result).KV, nil)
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

func (g *groupService) applied(s *Sim, sn *simNode, installed bool) {
	state := sn.rep.(groupReplica).state
	official, known := g.official()
	if num := state.Config().Num; num != 0 && (installed || !g.checked[sn.id]) {
		g.checked[sn.id] = true
		switch {
		case !known:
			s.violation(ShardOwnership, fmt.Sprintf("n%d goes by configuration %d, which the shard controller has not made", sn.id, num))
		case state.ID() != g.id || !state.Config().Equal(official):
			s.violation(ShardOwnership, fmt.Sprintf("n%d goes by %v as group %d, but the shard controller made %v",
				sn.id, state.Config(), state.ID(), official))
		case !g.serving:
			g.serving = true
			s.record(Event{Kind: EvAdopt, Node: sn.id, Term: sn.rep.Status().Term,
				Detail: fmt.Sprintf("%v from now on: g%d serves %d shards", official, g.id, official.Owned()[g.id])})
		}
	}
	for i := range shard.Count {
		store := state.Shard(i)
		if store == nil {
			continue
		}
		for _, key := range store.Keys() {
			if why := g.notOurs(key, official, known); why != "" && !g.reported[key] {
				g.reported[key] = true
				s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d stores %s, but %s", sn.id, g.id, key, why))
			}
		}
	}
}

// notOurs says why this group must not serve key, or returns "" if it may.
func (g *groupService) notOurs(key string, official shard.Config, known bool) string {
	i := shard.Of(key)
	switch {
	case !known:
		return "there is no configuration yet"
	case official.Shards[i] != g.id:
		return fmt.Sprintf("shard %d belongs to g%d in configuration %d", i, official.Shards[i], official.Num)
	default:
		return ""
	}
}
