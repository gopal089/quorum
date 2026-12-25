package sim

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/shard"
)

// shardReferee watches all data groups of a sharded Quorum together. It
// reads along in their logs: as soon as an entry is committed, which shows
// when the first node of the group applies it, the referee applies it to a
// copy of the group's state and looks at what that has changed. It also
// keeps the truth: a copy of every shard to which each request is applied
// that any group carries out, in that order.
//
// It checks two properties.
//
// ShardOwnership is about who serves a shard. Every group goes through the
// configurations in order, exactly as the shard controller made them, and
// goes on only when all shards have moved. It serves only shards that these
// configurations give to it, and never while another group still does.
//
// NoDataLost is about what is in it. When a shard gets a new owner, it has
// everything in it that it had: all keys, and all that is needed to
// recognise a retried request. The old owner's copy is deleted only once the
// new owner has all of this. No request is answered in another way than a
// single copy of the shard would. And when the shard controller says that a
// group can be shut down, the group has nothing left that anybody needs.
type shardReferee struct {
	sharded *Sharded
	truth   [shard.Count]*kv.Store
	server  [shard.Count]shard.GroupID // who serves each shard now, or NoGroup
	served  [shard.Count]bool          // somebody has served the shard before
	states  []*group.State             // what each group's log has led to, by ID-1
	index   []uint64                   // the last entry that states has, by ID-1
	carried map[requestKey]shard.GroupID
}

func newShardReferee(s *Sharded) *shardReferee {
	r := &shardReferee{sharded: s, carried: make(map[requestKey]shard.GroupID), index: make([]uint64, s.cfg.DataGroups)}
	for i := range r.truth {
		r.truth[i] = kv.NewStore()
	}
	for range s.cfg.DataGroups {
		r.states = append(r.states, group.NewStateWithBugs(s.cfg.Bugs))
	}
	return r
}

// committed takes a group's next committed entry. sn is the first node that
// has applied it.
func (r *shardReferee) committed(id shard.GroupID, s *Sim, sn *simNode, e raft.Entry) {
	r.index[id-1] = e.Index
	if e.IsNoop() {
		return
	}
	var cmd group.Command
	if err := cmd.UnmarshalBinary(e.Data); err != nil {
		s.violation(Simulator, fmt.Sprintf("n%d applied entry %d, which the referee cannot read: %v", sn.id, e.Index, err))
		return
	}
	if cmd.Adopt == nil && cmd.Stop == nil && cmd.Drop == nil && cmd.Piece == nil {
		r.request(id, s, sn, cmd)
		return
	}
	r.step(id, s, sn, cmd)
}

// request takes a client's request that a group had in its log.
func (r *shardReferee) request(id shard.GroupID, s *Sim, sn *simNode, cmd group.Command) {
	state, i := r.states[id-1], shard.Of(cmd.KV.Key)
	serves := state.Serves(i)
	res, err := state.Apply(cmd)
	var wrong *group.WrongGroupError
	if errors.As(err, &wrong) {
		r.sharded.stats.LateRefusals++
		return
	}
	what := fmt.Sprintf("n%d of g%d carried out c%d's %s", sn.id, id, cmd.KV.ClientID, describeCommand(cmd.KV))
	if !serves || r.server[i] != id {
		s.violation(ShardOwnership, fmt.Sprintf("%s, but %s", what, r.whoServes(i)))
		return
	}
	want, wantErr := r.truth[i].Apply(cmd.KV)
	if got := res.KV; got.Found != want.Found || string(got.Value) != string(want.Value) || got.Duplicate != want.Duplicate || errorText(err) != errorText(wantErr) {
		s.violation(NoDataLost, fmt.Sprintf("%s and got %s, but a store that has everything says %s", what, describeResult(got, err), describeResult(want, wantErr)))
		return
	}
	switch k := (requestKey{cmd.KV.ClientID, cmd.KV.Seq}); {
	case !res.KV.Duplicate:
		r.carried[k] = id
	case r.carried[k] != id:
		r.sharded.stats.Recognised++
	}
}

func describeResult(res kv.Result, err error) string {
	switch {
	case err != nil:
		return err.Error()
	case res.Duplicate:
		return "that it had done so before"
	case res.Found && res.Value != nil:
		return fmt.Sprintf("%q", res.Value)
	case res.Found:
		return "that the key was there"
	default:
		return "that the key was not there"
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// whoServes says who serves a shard now.
func (r *shardReferee) whoServes(i int) string {
	if r.server[i] == shard.NoGroup {
		return fmt.Sprintf("nobody serves shard %d now", i)
	}
	return fmt.Sprintf("g%d serves shard %d", r.server[i], i)
}

// step takes one of the commands that move shards.
func (r *shardReferee) step(id shard.GroupID, s *Sim, sn *simNode, cmd group.Command) {
	state := r.states[id-1]
	num, settled := state.ConfigNum(), state.Settled()
	var had, served [shard.Count]bool
	for i := range shard.Count {
		had[i], served[i] = state.Shard(i) != nil, state.Serves(i)
	}
	if _, err := state.Apply(cmd); err != nil {
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d got something that is not for it: %v", sn.id, id, err))
		return
	}
	term := sn.rep.Status().Term
	if now := state.ConfigNum(); now != num {
		r.checkAdoption(id, s, sn, cmd.Adopt, num, settled)
		s.record(Event{Kind: EvAdopt, Node: sn.id, Term: term, Detail: r.describeAdoption(id)})
	}
	for i := range shard.Count {
		has, serves, quiet := state.Shard(i) != nil, state.Serves(i), isEmpty(r.truth[i])
		if had[i] && !has {
			s.record(Event{Kind: EvShard, Node: sn.id, Term: term, Quiet: quiet, Detail: "deletes its copy of " + describeShard(i, r.truth[i])})
			r.checkDeletion(id, s, sn, i)
		}
		if served[i] && !serves && r.server[i] == id {
			r.server[i] = shard.NoGroup
			s.record(Event{Kind: EvShard, Node: sn.id, Term: term, Quiet: quiet,
				Detail: fmt.Sprintf("stops serving %s, which goes to g%d", describeShard(i, r.truth[i]), state.Config().Shards[i])})
		}
		if !served[i] && serves {
			r.checkStart(id, s, sn, i)
			r.server[i], r.served[i] = id, true
			if num == state.ConfigNum() { // it did not come out of nowhere, with the configuration
				r.sharded.stats.Moves++
				if !quiet {
					r.sharded.stats.DataMoves++
				}
				s.record(Event{Kind: EvShard, Node: sn.id, Term: term, Quiet: quiet,
					Detail: "has all of " + describeShard(i, r.truth[i]) + ", and serves it from now on"})
			}
		}
	}
}

// checkAdoption checks that a group was right to go to a configuration. num
// is the one it was at before, and settled says whether it had finished it.
func (r *shardReferee) checkAdoption(id shard.GroupID, s *Sim, sn *simNode, a *group.Adoption, num uint64, settled bool) {
	state := r.states[id-1]
	cfg := state.Config()
	official, known := r.sharded.official(cfg.Num)
	switch {
	case !known:
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d goes to configuration %d, which the shard controller has not made", sn.id, id, cfg.Num))
	case state.ID() != id || !cfg.Equal(official):
		s.violation(ShardOwnership, fmt.Sprintf("n%d goes to %v as group %d, but the shard controller made %v, and it is part of g%d", sn.id, cfg, state.ID(), official, id))
	case !a.Start && cfg.Num != num+1:
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d goes from configuration %d to %d", sn.id, id, num, cfg.Num))
	case !settled:
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d goes to configuration %d, but has not finished %d", sn.id, id, cfg.Num, num))
	}
	if before, known := r.sharded.official(num); known && num > 0 {
		for i, owner := range before.Shards {
			if (owner == id) != (r.server[i] == id) {
				s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d has finished configuration %d, which gives shard %d to g%d, but %s",
					sn.id, id, num, i, owner, r.whoServes(i)))
				return
			}
		}
	}
}

// checkStart checks that a group may start to serve shard i, and has
// everything that is in it.
func (r *shardReferee) checkStart(id shard.GroupID, s *Sim, sn *simNode, i int) {
	state := r.states[id-1]
	if r.server[i] != shard.NoGroup {
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d starts to serve shard %d, but %s", sn.id, id, i, r.whoServes(i)))
	}
	if cfg, known := r.sharded.official(state.ConfigNum()); !known || cfg.Shards[i] != id {
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d starts to serve shard %d, which configuration %d does not give to it", sn.id, id, i, cfg.Num))
	}
	if what := missing(state.Shard(i), r.truth[i]); what != "" {
		s.violation(NoDataLost, fmt.Sprintf("n%d of g%d starts to serve shard %d, but %s", sn.id, id, i, what))
	}
}

// checkDeletion checks that a group that has just deleted its copy of shard
// i was not the only one to have all of it.
func (r *shardReferee) checkDeletion(id shard.GroupID, s *Sim, sn *simNode, i int) {
	if r.holder(i) == shard.NoGroup {
		s.violation(NoDataLost, fmt.Sprintf("n%d of g%d deletes its copy of %s, but no other group has all of it", sn.id, id, describeShard(i, r.truth[i])))
	}
}

// holder returns a group that has all of shard i, or NoGroup.
func (r *shardReferee) holder(i int) shard.GroupID {
	for n, state := range r.states {
		if store := state.Shard(i); store != nil && missing(store, r.truth[i]) == "" {
			return shard.GroupID(n + 1)
		}
	}
	return shard.NoGroup
}

// missing says what is missing in a store that should be like the truth, or
// returns "" if nothing is.
func missing(store, truth *kv.Store) string {
	if store.Hash() == truth.Hash() {
		return ""
	}
	got, want := contents(store), contents(truth)
	for _, key := range slices.Sorted(maps.Keys(want)) {
		if value, ok := got[key]; !ok {
			return fmt.Sprintf("%s is not there", key)
		} else if value != want[key] {
			return fmt.Sprintf("%s is %q, and should be %q", key, value, want[key])
		}
	}
	if len(got) > len(want) {
		return fmt.Sprintf("it has %d keys, and should have %d", len(got), len(want))
	}
	return fmt.Sprintf("it does not know the clients' latest requests (it knows of %d clients, and should of %d)", store.Sessions(), truth.Sessions())
}

// answering looks at an answer that a node is about to send to a client. A
// write was judged when it was carried out. A read leaves no trace in the
// log, and is answered from the node's state as it is now.
func (r *shardReferee) answering(id shard.GroupID, s *Sim, sn *simNode, cmd group.Command, err error) {
	if err != nil || cmd.Piece != nil || cmd.KV.Op != kv.OpGet || s.cfg.LogReads {
		return
	}
	i := shard.Of(cmd.KV.Key)
	if state := sn.rep.(groupReplica).state; !state.Serves(i) {
		s.violation(ShardOwnership, fmt.Sprintf("n%d of g%d answers c%d's %s, but does not serve shard %d: %s",
			sn.id, id, cmd.KV.ClientID, describeCommand(cmd.KV), i, r.whoServes(i)))
	}
}

// applied compares a node that has just applied an entry with what the
// referee has made of the same log.
func (r *shardReferee) applied(id shard.GroupID, s *Sim, sn *simNode) {
	index := sn.appliedBase + uint64(len(sn.applied))
	if _, seen := s.states[index]; !seen && index == r.index[id-1] {
		s.states[index] = snapRecord{hash: r.states[id-1].Hash()} // for Sim.checkState
	}
}

// shutDown is called before a group is shut down for good.
func (r *shardReferee) shutDown(g *dataGroup) {
	state := r.states[g.id-1]
	for i := range shard.Count {
		if store := state.Shard(i); store != nil {
			g.sim.violation(NoDataLost, fmt.Sprintf("g%d is shut down because the shard controller said that it can be, but it still has %s", g.id, describeShard(i, store)))
			return
		}
	}
	for n, other := range r.states {
		for _, m := range other.View().Moves {
			if m.To == g.id {
				g.sim.violation(NoDataLost, fmt.Sprintf("g%d is shut down because the shard controller said that it can be, but g%d still needs its answer about shard %d", g.id, n+1, m.Shard))
				return
			}
		}
	}
}

// newServers is called when a group that was shut down gets new servers.
func (r *shardReferee) newServers(g *dataGroup) {
	r.states[g.id-1] = group.NewStateWithBugs(r.sharded.cfg.Bugs)
	r.index[g.id-1] = 0
}

// LostData looks for shards that no group has all of, and describes the
// first one, or returns "". It is another way to look at NoDataLost, which
// does not depend on when anything happened.
func (s *Sharded) LostData() string {
	for i := range shard.Count {
		if s.referee.served[i] && s.referee.holder(i) == shard.NoGroup {
			return fmt.Sprintf("no group has all of %s", describeShard(i, s.referee.truth[i]))
		}
	}
	return ""
}

// describeAdoption says what a configuration that a group has just gone to
// means for the group.
func (r *shardReferee) describeAdoption(id shard.GroupID) string {
	v := r.states[id-1].View()
	parts := []string{fmt.Sprintf("serves %d shards", v.Serving-len(v.Moves))}
	count := func(n int, groups map[shard.GroupID]int, format string) {
		for _, other := range slices.Sorted(maps.Keys(groups)) {
			parts = append(parts, fmt.Sprintf(format, groups[other], other))
		}
	}
	to, from := make(map[shard.GroupID]int), make(map[shard.GroupID]int)
	for _, m := range v.Moves {
		to[m.To]++
	}
	for _, a := range v.Arrivals {
		from[a.From]++
	}
	count(len(v.Moves), to, "hands over %d to g%d")
	count(len(v.Arrivals), from, "gets %d from g%d")
	return fmt.Sprintf("%v from now on: g%d %s", v.Config, id, strings.Join(parts, ", "))
}
