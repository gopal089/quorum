package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"

	"github.com/gopal089/quorum/group"
)

// Peer talks to a data group for another one, which hands shards over to it
// (see group.Handover). Unlike the other clients, it can be used by several
// goroutines at the same time.
type Peer struct {
	opts Options
	id   uint64
	hc   *http.Client
	seq  atomic.Uint64
	// leader is the last known leader's address: every request looks for the
	// leader on its own, but starts with this one.
	leader atomic.Pointer[string]
}

// NewPeer returns a client for the data group at opts.Servers.
func NewPeer(opts Options) (*Peer, error) {
	opts, hc, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Peer{opts: opts, id: opts.ClientID, hc: hc}, nil
}

// Send sends a piece of a shard and returns how much of the shard the group
// has after that. The group has saved the piece by then, on a majority of
// its nodes. A piece without data just asks. To send a piece twice does no
// harm.
//
// A *StatusError with code 409 means that the shard is not for this group.
func (p *Peer) Send(ctx context.Context, piece group.Piece) (group.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, p.opts.Timeout)
	defer cancel()
	c := newCluster(p.hc, p.opts.AttemptTimeout, p.opts.Servers)
	seq := p.seq.Add(1)
	c.next = int(seq % uint64(len(p.opts.Servers)))
	if last := p.leader.Load(); last != nil {
		c.leader = *last
	}
	r, err := c.do(ctx, request{method: http.MethodPut, path: piecePath(piece), body: piece.Data, clientID: p.id, seq: seq,
		what: fmt.Sprintf("hand shard %d over to group %d", piece.Shard, piece.To)})
	if err != nil {
		return group.Receipt{}, err
	}
	leader := c.leader
	p.leader.Store(&leader)
	if r.status != http.StatusOK {
		return group.Receipt{}, r.err()
	}
	var receipt group.Receipt
	if err := json.Unmarshal(r.body, &receipt); err != nil {
		return group.Receipt{}, fmt.Errorf("quorum: the answer to a piece of shard %d is not a receipt: %w", piece.Shard, err)
	}
	return receipt, nil
}

// piecePath returns the path and query of the request that sends a piece.
func piecePath(p group.Piece) string {
	q := url.Values{}
	for name, value := range map[string]uint64{"config": p.Config, "from": uint64(p.From), "to": uint64(p.To),
		"sum": p.Sum, "total": p.Total, "offset": p.Offset} {
		q.Set(name, strconv.FormatUint(value, 10))
	}
	return fmt.Sprintf("/shards/%d?%s", p.Shard, q.Encode())
}
