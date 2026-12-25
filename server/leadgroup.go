package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/shard"
)

// movesAtOnce is how many shards a group hands over to another one at the
// same time. Nobody serves these shards for the moment it takes to send
// them, so this should not be many. All others keep working.
const movesAtOnce = 4

// leadGroup runs for as long as the node does. While the node is the leader
// of its group, it does what a leader has to do on top of answering
// requests: follow the configurations of the shard controller, and hand over
// shards to other groups.
//
// The decisions are made by group.Follower and group.Handover, the same code
// that the simulator runs. This only carries them out, over real networks.
// Everything that must not be forgotten is in the group's log. If this node
// crashes, or stops being the leader, the next leader goes on from there.
func (g *Group) leadGroup(ctx context.Context) {
	defer close(g.leadDone)
	var follower *group.Follower
	peers := make(map[string]*client.Peer) // by the addresses of their servers
	said := ""                             // the last problem that was logged
	for {
		more := false
		if !g.leads() {
			follower = nil // the next leader starts anew
		} else {
			if follower == nil {
				follower = new(group.Follower)
			}
			err := g.handOverAll(ctx, peers)
			if err == nil {
				more, err = g.follow(ctx, follower)
			}
			if problem := fmt.Sprint(err); err != nil && ctx.Err() == nil && problem != said {
				said = problem // once is enough: this goes on until it works
				g.log.Info("cannot follow the shard controller right now; trying again until it works", "err", err)
			} else if err == nil {
				said = ""
			}
		}
		if more {
			continue
		}
		select {
		case <-g.viewed: // something has changed, so there may be something to do
		case <-time.After(g.poll):
		case <-ctx.Done():
			return
		case <-g.done:
			return
		}
	}
}

// follow asks the shard controller what the group has to know next, and lets
// the group go to the next configuration if there is one. It returns true if
// there is more to do at once.
func (g *Group) follow(ctx context.Context, f *group.Follower) (more bool, err error) {
	ask, ok := f.Next(g.id, *g.view.Load())
	if !ok {
		return false, nil // shards still have to arrive
	}
	res, err := g.controller.Do(ctx, ask)
	if errors.Is(err, shard.ErrUnknownConfig) && ask.Op == shard.OpQuery {
		return false, nil // the group is at the newest configuration
	}
	if err != nil {
		return false, err
	}
	cmd, more := f.Heard(g.id, ask, res)
	if cmd == nil {
		return more, nil
	}
	if _, err := g.do(ctx, *cmd, new(histogram)); err != nil {
		return false, fmt.Errorf("go to configuration %d: %w", cmd.Adopt.Config.Num, err)
	}
	return more, nil
}

// errNotReady means that another group has not reached the configuration yet
// that gives it a shard.
var errNotReady = errors.New("it is still at an earlier configuration")

// handOverAll tries to hand over every shard that has to go to another
// group. It returns an error if that did not work for some of them.
func (g *Group) handOverAll(ctx context.Context, peers map[string]*client.Peer) error {
	moves := make(map[shard.GroupID][]group.Move)
	for _, m := range g.view.Load().Moves {
		moves[m.To] = append(moves[m.To], m)
	}
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []string
	)
	for to, moves := range moves {
		servers := strings.Join(moves[0].Servers, " ")
		if peers[servers] == nil {
			peer, err := client.NewPeer(client.Options{Servers: moves[0].Servers, Timeout: DefaultRequestTimeout, AttemptTimeout: DefaultRequestTimeout / 2})
			if err != nil {
				return fmt.Errorf("group %d: %w", to, err)
			}
			peers[servers] = peer
		}
		peer := peers[servers]
		wg.Go(func() {
			if err := g.handOverTo(ctx, peer, moves); err != nil {
				mu.Lock()
				defer mu.Unlock()
				errs = append(errs, fmt.Sprintf("group %d: %v", to, err))
			}
		})
	}
	wg.Wait()
	if len(errs) == 0 {
		return nil
	}
	slices.Sort(errs)
	return fmt.Errorf("hand over shards to %s", strings.Join(errs, "; to "))
}

// handOverTo hands over shards to one group, a few at a time. After an error
// it stops, since the next shards would not fare any better.
func (g *Group) handOverTo(ctx context.Context, peer *client.Peer, moves []group.Move) error {
	var (
		wg      sync.WaitGroup
		next    atomic.Int64
		reached atomic.Uint64 // the configuration that the other group is at, as far as it has said
		failed  atomic.Pointer[error]
	)
	for range min(movesAtOnce, len(moves)) {
		wg.Go(func() {
			for failed.Load() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(moves) {
					return
				}
				if err := g.handOver(ctx, peer, moves[i], &reached); err != nil {
					failed.CompareAndSwap(nil, &err)
				}
			}
		})
	}
	wg.Wait()
	if err := failed.Load(); err != nil {
		return *err
	}
	return nil
}

// handOver hands over one shard. It returns nil once the shard has moved.
func (g *Group) handOver(ctx context.Context, peer *client.Peer, m group.Move, reached *atomic.Uint64) error {
	h := group.Handover{Reached: reached.Load()}
	for {
		send, propose := h.Next(m, g.pieceSize)
		switch {
		case propose != nil:
			if _, err := g.do(ctx, *propose, new(histogram)); err != nil {
				return err
			}
			// The group has just changed what it does with the shard.
			moves := g.view.Load().Moves
			i := slices.IndexFunc(moves, func(now group.Move) bool { return now.MoveID == m.MoveID })
			if i < 0 {
				g.log.Debug("handed over a shard", "shard", m.Shard, "to_group", uint64(m.To), "configuration", m.Config)
				return nil
			}
			m = moves[i]
		case send != nil:
			r, err := peer.Send(ctx, *send)
			if err != nil {
				return err
			}
			h.Heard(r)
			if !h.Ready(m) {
				return errNotReady
			}
			reached.Store(max(reached.Load(), r.Config))
		default:
			return fmt.Errorf("it says that it has shard %d already, but this group still serves it", m.Shard)
		}
	}
}
