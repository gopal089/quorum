package group

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// ErrInvalidCommand is returned (wrapped) for commands that no data group
// can carry out and for bytes that are not a valid encoded command.
var ErrInvalidCommand = errors.New("group: invalid command")

// Command is one entry in the log of a data group: a client's key-value
// command, or one of the steps by which shards move between groups. At most
// one of the pointers may be set.
//
// Encoded layout, produced by MarshalBinary (all numbers are uvarints):
//
//	'K' and the encoded kv.Command
//	'A' group, 1 if it starts there or else 0, the encoded shard.Config
//	'H' configuration, shard                                   (Stop: "halt")
//	'P' configuration, shard, from, to, sum, total, offset, data
//	'D' configuration, shard                                   (Drop)
type Command struct {
	// KV is what a client asks for, unless one of the others is set.
	KV kv.Command
	// Adopt makes the group go to a configuration.
	Adopt *Adoption
	// Stop makes the group stop serving a shard that it has to hand over,
	// now that the new owner is ready for it. From then on the group's copy
	// of the shard does not change any more.
	Stop *MoveID
	// Piece gives the group a piece of a shard that comes from another group.
	// With the last piece, the group starts to serve the shard.
	Piece *Piece
	// Drop makes the group delete its copy of a shard that it has handed
	// over, now that the new owner has said that it has all of it.
	Drop *MoveID
}

// Adoption is a group's decision to go to a configuration. It goes through
// the group's log like a write, so that all of its servers change what they
// serve at the same point of the log.
type Adoption struct {
	// Group says which group the servers with this log are.
	Group  shard.GroupID
	Config shard.Config
	// Start says that this is where a new group starts, with no data at all.
	// It may be any configuration in which the group owns nothing. Without
	// Start, it has to be the configuration after the one the group is at.
	Start bool
}

// MoveID names one move: a shard, and the number of the configuration that
// gives it to another group. A configuration moves each shard at most once.
type MoveID struct {
	Config uint64
	Shard  int
}

// Piece is a part of a shard on its way from its old owner to its new one.
//
// A shard travels as the snapshot of its key-value store. That has all of
// its keys, and also the memory that recognises clients' retried requests:
// without it, the new owner would carry out a request again that the old one
// has already carried out. The snapshot is cut into pieces, so that no log
// entry gets too large.
type Piece struct {
	MoveID
	From, To shard.GroupID
	// Sum is the fingerprint of the whole snapshot, and Total its length.
	Sum, Total uint64
	// Data are the bytes from Offset on. A piece without data is a question:
	// it changes nothing, and is answered like any other.
	Offset uint64
	Data   []byte
}

// Receipt is a group's answer to a Piece: how much of the shard it has.
type Receipt struct {
	// Config is the configuration that the group is at. If that is an earlier
	// one than the shard's move, the group cannot take the shard yet.
	Config uint64 `json:"config"`
	// Next is the offset of the piece that the group needs next.
	Next uint64 `json:"next"`
	// Done says that the group has all of the shard, saved for good.
	Done bool `json:"done"`
}

// MaxPieceSize is the largest number of bytes in a Piece, as large as the
// largest value a client can write.
const MaxPieceSize = kv.MaxValueSize

// The first byte of an encoded command. No other service's commands start
// with one of these (see kv.Command and shard.Command), so a node that is
// started on another service's log notices at once.
const (
	formatKV    = 'K'
	formatAdopt = 'A'
	formatStop  = 'H'
	formatPiece = 'P'
	formatDrop  = 'D'
)

// Validate reports whether c is well formed. It does not look at what the
// group has or serves: that depends on the State.
func (c Command) Validate() error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%w: %w", ErrInvalidCommand, fmt.Errorf(format, args...))
	}
	set := 0
	for _, is := range []bool{c.Adopt != nil, c.Stop != nil, c.Piece != nil, c.Drop != nil} {
		if is {
			set++
		}
	}
	switch {
	case set > 1:
		return fail("it asks for %d things at once", set)
	case c.Adopt != nil:
		a := c.Adopt
		if a.Group == shard.NoGroup {
			return fail("a configuration needs the ID of the group that goes to it")
		}
		if len(a.Config.Groups) == 0 {
			return fail("configuration %d has no groups", a.Config.Num)
		}
		if err := a.Config.Validate(); err != nil {
			return fail("%w", err)
		}
		if owned := a.Config.Owned()[a.Group]; a.Start && owned > 0 {
			return fail("group %d cannot start without any data at configuration %d, because it owns %d shards there: is its data lost?",
				a.Group, a.Config.Num, owned)
		}
	case c.Stop != nil:
		return c.Stop.validate()
	case c.Drop != nil:
		return c.Drop.validate()
	case c.Piece != nil:
		p := c.Piece
		if err := p.MoveID.validate(); err != nil {
			return err
		}
		switch size := uint64(len(p.Data)); {
		case p.From == shard.NoGroup || p.To == shard.NoGroup || p.From == p.To:
			return fail("a shard cannot move from group %d to group %d", p.From, p.To)
		case size > MaxPieceSize:
			return fail("a piece of %d bytes is too large (limit %d)", size, MaxPieceSize)
		case size > p.Total || p.Offset > p.Total-size:
			return fail("a piece of %d bytes at offset %d does not fit in a shard of %d", size, p.Offset, p.Total)
		}
	default:
		return c.KV.Validate()
	}
	return nil
}

func (id MoveID) validate() error {
	if id.Config < 2 {
		return fmt.Errorf("%w: configuration %d cannot move a shard: nobody had one before", ErrInvalidCommand, id.Config)
	}
	if id.Shard < 0 || id.Shard >= shard.Count {
		return fmt.Errorf("%w: there is no shard %d", ErrInvalidCommand, id.Shard)
	}
	return nil
}

// ReadOnly reports whether c changes nothing: a GET, or a Piece that only
// asks.
func (c Command) ReadOnly() bool {
	switch {
	case c.Piece != nil:
		return len(c.Piece.Data) == 0
	case c.Adopt != nil || c.Stop != nil || c.Drop != nil:
		return false
	default:
		return c.KV.Op == kv.OpGet
	}
}

// MarshalBinary encodes a valid command.
func (c Command) MarshalBinary() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	switch {
	case c.Adopt != nil:
		b := binary.AppendUvarint([]byte{formatAdopt}, uint64(c.Adopt.Group))
		start := byte(0)
		if c.Adopt.Start {
			start = 1
		}
		data, err := c.Adopt.Config.MarshalBinary()
		return append(append(b, start), data...), err
	case c.Stop != nil:
		return c.Stop.append([]byte{formatStop}), nil
	case c.Drop != nil:
		return c.Drop.append([]byte{formatDrop}), nil
	case c.Piece != nil:
		p := c.Piece
		b := make([]byte, 0, 1+8*binary.MaxVarintLen64+len(p.Data))
		b = p.MoveID.append(append(b, formatPiece))
		for _, n := range []uint64{uint64(p.From), uint64(p.To), p.Sum, p.Total, p.Offset} {
			b = binary.AppendUvarint(b, n)
		}
		return append(b, p.Data...), nil
	default:
		data, err := c.KV.MarshalBinary()
		return append([]byte{formatKV}, data...), err
	}
}

func (id MoveID) append(b []byte) []byte {
	return binary.AppendUvarint(binary.AppendUvarint(b, id.Config), uint64(id.Shard))
}

// UnmarshalBinary decodes a command produced by MarshalBinary and validates
// it. The decoded command does not share memory with data.
func (c *Command) UnmarshalBinary(data []byte) error {
	d := reader{b: data, bad: ErrInvalidCommand}
	var cmd Command
	switch format := d.byte("format"); format {
	case formatKV:
		if err := cmd.KV.UnmarshalBinary(d.rest()); err != nil {
			return err
		}
	case formatAdopt:
		cmd.Adopt = &Adoption{Group: shard.GroupID(d.uvarint("group"))}
		switch start := d.byte("start"); start {
		case 0, 1:
			cmd.Adopt.Start = start == 1
		default:
			d.fail("start is %d", start)
		}
		if d.err == nil {
			if err := cmd.Adopt.Config.UnmarshalBinary(d.rest()); err != nil {
				return fmt.Errorf("%w: %w", ErrInvalidCommand, err)
			}
		}
	case formatStop:
		cmd.Stop = d.moveID()
	case formatDrop:
		cmd.Drop = d.moveID()
	case formatPiece:
		p := &Piece{MoveID: *d.moveID(), From: shard.GroupID(d.uvarint("old owner")), To: shard.GroupID(d.uvarint("new owner"))}
		p.Sum, p.Total, p.Offset = d.uvarint("fingerprint"), d.uvarint("total"), d.uvarint("offset")
		if rest := d.rest(); len(rest) > 0 {
			p.Data = append([]byte(nil), rest...)
		}
		cmd.Piece = p
	default:
		d.fail("unknown format %#x: not a command of a data group", format)
	}
	if err := d.finish(); err != nil {
		return err
	}
	if err := cmd.Validate(); err != nil {
		return err
	}
	*c = cmd
	return nil
}

// fingerprint returns the Sum of a shard's encoded snapshot.
func fingerprint(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}

// reader reads encoded values from b one after the other. After the first
// error, which it keeps, every read returns zero.
type reader struct {
	b   []byte
	bad error // what err wraps
	err error
}

func (d *reader) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", d.bad, fmt.Sprintf(format, args...))
	}
}

// finish returns the first error, counting bytes left over as one.
func (d *reader) finish() error {
	if d.err == nil && len(d.b) != 0 {
		d.fail("%d unexpected bytes at the end", len(d.b))
	}
	return d.err
}

func (d *reader) byte(name string) byte {
	b := d.bytes(name, 1)
	if len(b) == 0 {
		return 0
	}
	return b[0]
}

// bytes reads the next n bytes, which share memory with the input.
func (d *reader) bytes(name string, n uint64) []byte {
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)) {
		d.fail("%s is cut short", name)
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}

// rest reads everything that is left.
func (d *reader) rest() []byte { return d.bytes("the rest", uint64(len(d.b))) }

func (d *reader) uvarint(name string) uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail("missing or malformed %s", name)
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *reader) moveID() *MoveID {
	id := &MoveID{Config: d.uvarint("configuration")}
	if i := d.uvarint("shard"); i < shard.Count {
		id.Shard = int(i)
	} else {
		d.fail("there is no shard %d", i)
	}
	return id
}
