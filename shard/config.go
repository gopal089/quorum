package shard

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// GroupID identifies a group: the servers that together store some of the
// shards. Whoever adds a group picks its ID.
type GroupID uint64

// NoGroup is the owner of a shard that nobody owns. That happens only when
// there are no groups at all.
const NoGroup GroupID = 0

var (
	// ErrGroupExists is the outcome of a Join for a group that is already
	// in the configuration.
	ErrGroupExists = errors.New("shard: the group already exists")
	// ErrUnknownGroup is the outcome of a Leave for a group that is not in
	// the configuration.
	ErrUnknownGroup = errors.New("shard: no such group")
	// ErrUnknownConfig is the outcome of a Query for a configuration that
	// does not exist (yet).
	ErrUnknownConfig = errors.New("shard: no such configuration")
)

// refusal is the error of a JOIN or LEAVE that could not be carried out. It
// holds what its text is made of, so that a snapshot can keep it and a
// retried request gets exactly the same error again.
type refusal struct {
	why   error // ErrGroupExists or ErrUnknownGroup
	group GroupID
	num   uint64 // the newest configuration at the time
}

func (r *refusal) Error() string {
	return fmt.Sprintf("%v: group %d, in configuration %d", r.why, r.group, r.num)
}

func (r *refusal) Unwrap() error { return r.why }

// Config is one configuration: which groups exist and which of them owns
// each shard. Configurations are numbered 0, 1, 2, ... and never change;
// adding or removing a group makes the next one. Configuration 0 has no
// groups, and nobody owns any shard.
type Config struct {
	Num uint64
	// Shards[i] is the group that owns shard i.
	Shards [Count]GroupID
	// Groups lists each group's servers, by group ID.
	Groups map[GroupID][]string
}

// Join returns the configuration after c in which group id exists too, with
// the given servers. The new group takes over its fair share of the shards,
// and no other shard moves. c is not changed. The error wraps
// ErrGroupExists, or ErrInvalidCommand if id or servers cannot be a group's.
func (c Config) Join(id GroupID, servers []string) (Config, error) {
	if err := validateGroup(id, servers); err != nil {
		return Config{}, fmt.Errorf("%w: %w", ErrInvalidCommand, err)
	}
	if _, ok := c.Groups[id]; ok {
		return Config{}, &refusal{ErrGroupExists, id, c.Num}
	}
	next := c.Clone()
	next.Groups[id] = slices.Clone(servers)
	return next.rebalanced(), nil
}

// Leave returns the configuration after c without group id. The other groups
// share its shards, and no other shard moves. c is not changed. The error
// wraps ErrUnknownGroup.
func (c Config) Leave(id GroupID) (Config, error) {
	if _, ok := c.Groups[id]; !ok {
		return Config{}, &refusal{ErrUnknownGroup, id, c.Num}
	}
	next := c.Clone()
	delete(next.Groups, id)
	return next.rebalanced(), nil
}

// rebalanced gives c the next number and spreads its shards over its groups.
func (c Config) rebalanced() Config {
	c.Num++
	c.Shards = rebalance(c.Shards, byID(c.Groups))
	return c
}

// History is every configuration so far, by number: History[i].Num == i. It
// is never empty, since configuration 0 always exists.
type History []Config

// NewHistory returns a history with nothing but configuration 0.
func NewHistory() History { return History{{Groups: map[GroupID][]string{}}} }

// Answer returns what cmd has to be answered at this point of the history:
// for a JOIN or LEAVE the configuration it makes, which is the next one, and
// for a QUERY the one it asks for. It changes nothing: a new configuration
// still has to be appended. The answer to a QUERY shares memory with h.
func (h History) Answer(cmd Command) (Config, error) {
	newest := h[len(h)-1]
	switch cmd.Op {
	case OpJoin:
		return newest.Join(cmd.Group, cmd.Servers)
	case OpLeave:
		return newest.Leave(cmd.Group)
	case OpQuery:
		if cmd.Num == Latest {
			return newest, nil
		}
		if cmd.Num > newest.Num {
			return Config{}, fmt.Errorf("%w: asked for %d, the newest is %d", ErrUnknownConfig, cmd.Num, newest.Num)
		}
		return h[cmd.Num], nil
	default:
		return Config{}, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, uint8(cmd.Op))
	}
}

// byID lists the IDs of groups, lowest first. Go walks a map in a different,
// random order every time, so the IDs have to be sorted: with the map's own
// order, each node would come up with a different configuration.
func byID(groups map[GroupID][]string) []GroupID {
	return slices.Sorted(maps.Keys(groups))
}

// rebalance returns new owners for the shards: spread evenly over groups,
// with as few shards as possible changing owner.
//
// Evenly means that no group has two shards more than another. With n
// groups each one gets Count/n shards, and the remaining Count%n shards go
// to that many different groups, one each.
//
// Who gets one of those extra shards decides how many shards move. A group
// that owns more than Count/n shards now can keep one more of them, which
// saves a move; a group that owns fewer has to be given it. So the extra
// shards go to the groups that own the most. After that, every group keeps
// what it has, up to its share, and only the rest moves.
//
// The result depends on nothing but the arguments. Ties are broken by the
// order of groups, and shards are handed out from the lowest number up.
func rebalance(owners [Count]GroupID, groups []GroupID) [Count]GroupID {
	if len(groups) == 0 {
		return [Count]GroupID{} // all NoGroup
	}
	owned := make(map[GroupID]int)
	for _, g := range owners {
		owned[g]++
	}
	mostFirst := slices.Clone(groups)
	slices.SortStableFunc(mostFirst, func(a, b GroupID) int { return cmp.Compare(owned[b], owned[a]) })

	// room[g] is how many shards g may still keep or take. It stays 0 for
	// groups that have left and for NoGroup.
	room := make(map[GroupID]int)
	for i, g := range mostFirst {
		room[g] = Count / len(groups)
		if i < Count%len(groups) {
			room[g]++
		}
	}
	var moving []int
	for i, g := range owners {
		if room[g] > 0 {
			room[g]--
		} else {
			moving = append(moving, i)
		}
	}
	for _, g := range groups {
		for _, i := range moving[:room[g]] {
			owners[i] = g
		}
		moving = moving[room[g]:]
	}
	return owners
}

// validate reports what makes c impossible as a stored configuration. It
// does not ask for an even spread: how to spread shards is a policy that may
// change one day, and configurations made before that must stay readable.
func (c Config) validate() error {
	if len(c.Groups) == 0 && c.Shards != [Count]GroupID{} {
		return errors.New("shards have owners, but there are no groups")
	}
	for _, id := range byID(c.Groups) {
		if err := validateGroup(id, c.Groups[id]); err != nil {
			return err
		}
	}
	for i, g := range c.Shards {
		if _, ok := c.Groups[g]; !ok && len(c.Groups) > 0 {
			return fmt.Errorf("shard %d is owned by group %d, which does not exist", i, g)
		}
	}
	return nil
}

// Clone returns a copy of c that shares no memory with it.
func (c Config) Clone() Config {
	groups := make(map[GroupID][]string, len(c.Groups))
	for id, servers := range c.Groups {
		groups[id] = slices.Clone(servers)
	}
	c.Groups = groups
	return c
}

// Equal reports whether c and d are the same configuration.
func (c Config) Equal(d Config) bool {
	return c.Num == d.Num && c.Shards == d.Shards && maps.EqualFunc(c.Groups, d.Groups, slices.Equal)
}

// Owned returns how many shards each group owns, including groups that own
// none.
func (c Config) Owned() map[GroupID]int {
	owned := make(map[GroupID]int, len(c.Groups))
	for id := range c.Groups {
		owned[id] = 0
	}
	for _, g := range c.Shards {
		if g != NoGroup {
			owned[g]++
		}
	}
	return owned
}

// String describes c in a few words, such as
// "configuration 3 (shards per group: g1 22, g2 21, g5 21)".
func (c Config) String() string {
	if len(c.Groups) == 0 {
		return fmt.Sprintf("configuration %d (no groups)", c.Num)
	}
	owned := c.Owned()
	parts := make([]string, 0, len(owned))
	for _, id := range slices.Sorted(maps.Keys(owned)) {
		parts = append(parts, fmt.Sprintf("g%d %d", id, owned[id]))
	}
	return fmt.Sprintf("configuration %d (shards per group: %s)", c.Num, strings.Join(parts, ", "))
}
