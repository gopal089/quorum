package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/shard"
)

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
			switch problem := fmt.Sprint(err); {
			case err == nil:
				said = ""
			case problem == said || ctx.Err() != nil: // once is enough: this goes on until it works
			case errors.Is(err, errNotReady):
				said = problem
				g.log.Info("waiting until other groups are ready to take their shards", "for", err)
			default:
				said = problem
				g.log.Warn("cannot go on with moving shards right now; trying again until it works", "err", err)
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
// that gives it a shard. That is nothing unusual: groups do not all go to a
// configuration at the same moment.
var errNotReady = errors.New("still at an earlier configuration")

// handOverAll tries to hand over every shard that has to go to another
// group. It returns an error if that did not work for some of them, which
// wraps errNotReady if that is the only reason.
func (g *Group) handOverAll(ctx context.Context, peers map[string]*client.Peer) error {
	moves := make(map[shard.GroupID][]group.Move)
	for _, m := range g.view.Load().Moves {
		moves[m.To] = append(moves[m.To], m)
	}
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		failed []error
	)
	fail := func(to shard.GroupID, err error) {
		mu.Lock()
		defer mu.Unlock()
		failed = append(failed, fmt.Errorf("group %d: %w", to, err))
	}
	for to, moves := range moves {
		servers := strings.Join(moves[0].Servers, " ")
		if peers[servers] == nil {
			peer, err := client.NewPeer(client.Options{Servers: moves[0].Servers, Timeout: DefaultRequestTimeout, AttemptTimeout: DefaultRequestTimeout / 2})
			if err != nil {
				fail(to, err)
				continue
			}
			peers[servers] = peer
		}
		peer := peers[servers]
		wg.Go(func() {
			if err := g.handOverTo(ctx, peer, moves); err != nil {
				fail(to, err)
			}
		})
	}
	wg.Wait()
	// What went wrong is more interesting than who is only late.
	if wrong := slices.DeleteFunc(slices.Clone(failed), func(err error) bool { return errors.Is(err, errNotReady) }); len(wrong) > 0 {
		failed = wrong
	}
	slices.SortFunc(failed, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
	return errors.Join(failed...)
}

// handOverTo hands over shards to one group, one after the other. Nobody
// serves a shard while it is on its way, and several at once would only slow
// each other down. The others keep working until it is their turn. After an
// error it stops, since the next shards would not fare any better.
func (g *Group) handOverTo(ctx context.Context, peer *client.Peer, moves []group.Move) error {
	var reached uint64 // the configuration that the other group is at, as far as it has said
	for _, m := range moves {
		if err := g.handOver(ctx, peer, m, &reached); err != nil {
			return err
		}
	}
	return nil
}

// handOver hands over one shard. It returns nil once the shard has moved.
func (g *Group) handOver(ctx context.Context, peer *client.Peer, m group.Move, reached *uint64) error {
	h := group.Handover{Reached: *reached}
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
			*reached = max(*reached, r.Config)
		default:
			return fmt.Errorf("claims to have shard %d already, but this group still serves it", m.Shard)
		}
	}
}
