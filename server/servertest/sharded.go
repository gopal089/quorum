package servertest

import (
	"slices"
	"testing"
	"time"

	"github.com/gopal089/quorum/server"
	"github.com/gopal089/quorum/shard"
)

// StartGroup is Start for data group id, with the shard controller at
// controllers.
func StartGroup(t testing.TB, n int, id shard.GroupID, controllers []string) *Cluster {
	t.Helper()
	return start(t, n, func(cfg server.Config) (Node, error) {
		return server.OpenGroup(server.GroupConfig{Config: cfg, Group: id, Controllers: controllers, PollInterval: 10 * time.Millisecond})
	})
}

// Sharded is a running sharded Quorum.
type Sharded struct {
	Controller *Cluster
	Groups     map[shard.GroupID]*Cluster
}

// StartSharded starts a shard controller and data groups with the given
// IDs, n nodes each. The groups have not joined yet: Join does that.
func StartSharded(t testing.TB, n int, ids ...shard.GroupID) *Sharded {
	t.Helper()
	s := &Sharded{Controller: StartController(t, n), Groups: make(map[shard.GroupID]*Cluster)}
	for _, id := range ids {
		s.Groups[id] = StartGroup(t, n, id, s.Controller.URLs())
	}
	return s
}

// Join returns the argument for a request to the shard controller to add
// the groups with the given IDs, or all groups if there are none.
func (s *Sharded) Join(ids ...shard.GroupID) map[shard.GroupID][]string {
	out := make(map[shard.GroupID][]string)
	for id, g := range s.Groups {
		if len(ids) == 0 || slices.Contains(ids, id) {
			out[id] = g.URLs()
		}
	}
	return out
}
