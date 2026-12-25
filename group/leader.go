package group

import (
	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// Follower decides what the leader of a group asks the shard controller, so
// that the group follows the configurations. Its user asks what Next says,
// tells Heard the answer, and puts the command that Heard returns into the
// group's log.
//
// A group that has just started has no configuration. It asks the controller
// how far it has come, because it may not be the first one with its ID: a
// group that has left can come back, on new servers with empty disks. Then
// it must not go through its predecessor's life again, and take over shards
// that were its own back then. After that, the group asks for the next
// configuration again and again. Each time it has finished one, it first says
// so. So the controller's records are never more than one configuration
// behind, and it can tell clients where a group is that does not answer them
// (see shard.Finder).
//
// The zero value is ready to use. It keeps nothing that would have to
// survive a crash: the next leader of the group starts with a new one.
type Follower struct {
	known    bool   // the controller knows the group
	start    uint64 // and says that it has nothing to do up to this configuration
	reported uint64 // the newest configuration that the controller knows the group has finished
}

// Next returns what group id has to ask the shard controller now, given the
// state it is in. It returns false if there is nothing to ask yet, because
// shards still have to move.
func (f *Follower) Next(id shard.GroupID, v View) (shard.Command, bool) {
	num := v.Config.Num
	switch {
	case num == 0 && !f.known:
		return shard.Command{Op: shard.OpGroups}, true
	case num == 0 && f.start > 0:
		return shard.Command{Op: shard.OpQuery, Num: f.start}, true
	case !v.Settled():
		return shard.Command{}, false
	case num > f.reported:
		return shard.Command{Op: shard.OpFinish, Group: id, Num: num}, true
	default:
		return shard.Command{Op: shard.OpQuery, Num: num + 1}, true
	}
}

// Heard takes the shard controller's answer to a command that Next returned.
// If the answer lets the group go to a configuration, Heard returns the
// command for the group's log, and otherwise nil.
//
// more says that Next has another question already, so there is no reason to
// wait before asking it.
func (f *Follower) Heard(id shard.GroupID, asked shard.Command, res shard.Result) (cmd *Command, more bool) {
	switch asked.Op {
	case shard.OpGroups:
		p, known := res.Groups[id]
		f.known, f.start = known, p.Finished
		return nil, known
	case shard.OpFinish:
		f.reported = max(f.reported, asked.Num)
		return nil, true
	default:
		return &Command{Adopt: &Adoption{Group: id, Config: res.Config, Start: f.known && asked.Num == f.start}}, true
	}
}

// Handover decides what the leader of a group does to hand one shard over to
// its new owner. Its user does what Next says, and tells Heard what the new
// owner answers.
//
//  1. Ask the new owner whether it is ready, that is, whether it has reached
//     the configuration that gives it the shard. As long as it is not, this
//     group goes on serving the shard. So a group that is down, or busy, does
//     not make a shard unavailable that it does not have yet.
//  2. Stop serving the shard. This goes through the group's own log, and
//     from then on the copy does not change any more.
//  3. Send the copy, piece by piece. The new owner puts each piece into its
//     log before it answers. With the last one it starts to serve the shard.
//  4. Once the new owner says that it has everything, delete the copy. This
//     goes through the group's own log again.
//
// A Handover keeps nothing that would have to survive a crash. The next
// leader of the group starts a new one: the log says whether the group has
// stopped serving the shard, and the new owner says how much of it it has.
type Handover struct {
	// Reached, if set, is a configuration that the new owner has reached, as
	// it has said before about another shard. That saves the first question.
	Reached uint64

	heard   bool
	receipt Receipt // the new owner's latest answer, if heard

	encoded []byte // the shard's snapshot, once the group has stopped serving it
	sum     uint64
}

// Next returns what to do now for a shard that the group has to hand over:
// send a piece to the new owner, or put a command into the group's own log.
// m has to be up to date (see State.View). A piece has at most size bytes of
// data.
//
// If the new owner is not ready yet, Next returns the same question again;
// see Ready.
func (h *Handover) Next(m Move, size int) (send *Piece, propose *Command) {
	if m.Stopped && h.encoded == nil {
		h.encoded = m.encode()
		h.sum = fingerprint(h.encoded)
	}
	if !h.heard && !m.Stopped && h.Reached >= m.Config {
		// The new owner is ready, and as this group is still serving the shard,
		// nobody can have sent any of it yet.
		h.Heard(Receipt{Config: h.Reached})
	}
	total := uint64(len(h.encoded))
	piece := &Piece{MoveID: m.MoveID, From: m.From, To: m.To, Sum: h.sum, Total: total}
	switch {
	case !h.Ready(m):
		return piece, nil
	case h.receipt.Done && m.Stopped:
		return nil, &Command{Drop: &m.MoveID}
	case h.receipt.Done:
		// The new owner has a shard that this group is still serving? That
		// cannot be. The safe thing is to keep it.
		return nil, nil
	case !m.Stopped:
		return nil, &Command{Stop: &m.MoveID}
	}
	piece.Offset = min(h.receipt.Next, total)
	piece.Data = h.encoded[piece.Offset:min(piece.Offset+uint64(size), total)]
	if m.bugs.Has(bugs.DeleteTooEarly) && piece.Offset+uint64(len(piece.Data)) == total {
		// Planted bug (k): it is on its way, so what do we need the copy for?
		propose = &Command{Drop: &m.MoveID}
	}
	return piece, propose
}

// Ready reports whether the new owner has said that it can take the shard.
func (h *Handover) Ready(m Move) bool { return h.heard && h.receipt.Config >= m.Config }

// Heard takes the new owner's answer to a piece.
func (h *Handover) Heard(r Receipt) { h.heard, h.receipt = true, r }

// encode returns the shard as it is sent to the new owner.
func (m Move) encode() []byte {
	if !m.bugs.Has(bugs.LoseRetryRecords) {
		return m.store.Snapshot()
	}
	// Planted bug (j): send only the keys and their values.
	bare := kv.NewStore()
	for _, key := range m.store.Keys() {
		res, _ := m.store.Apply(kv.Command{Op: kv.OpGet, Key: key})
		bare.Apply(kv.Command{Op: kv.OpPut, Key: key, Value: res.Value})
	}
	return bare.Snapshot()
}
