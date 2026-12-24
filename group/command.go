package group

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// ErrInvalidCommand is returned (wrapped) for commands that no data group
// can carry out and for bytes that are not a valid encoded command.
var ErrInvalidCommand = errors.New("group: invalid command")

// Command is one entry in the log of a data group: a client's key-value
// command, or a configuration for the group to serve by.
//
// Encoded layout, produced by MarshalBinary:
//
//	'K' and the encoded kv.Command
//	'C', the group's ID (a uvarint) and the encoded shard.Config
type Command struct {
	// KV is what a client asks for, unless Adopt is set.
	KV kv.Command
	// Adopt, if not nil, makes the group serve by a configuration.
	Adopt *Adoption
}

// Adoption is a group's decision to serve by a configuration. It goes
// through the group's log like a write, so that all of its servers start to
// serve (and to refuse) at the same point of the log.
type Adoption struct {
	// Group says which group the servers with this log are.
	Group shard.GroupID
	// Config is the configuration, which must be the one in use
	// (shard.InUse).
	Config shard.Config
}

// The first byte of an encoded command. No other service's commands start
// with one of these (see kv.Command and shard.Command), so a node that is
// started on another service's log notices at once.
const (
	formatKV    = 'K'
	formatAdopt = 'C'
)

// Validate reports whether c is well formed. It does not look at which
// group owns the key: that depends on the State.
func (c Command) Validate() error {
	if c.Adopt == nil {
		return c.KV.Validate()
	}
	a := c.Adopt
	switch {
	case a.Group == shard.NoGroup:
		return fmt.Errorf("%w: a configuration needs the ID of the group that adopts it", ErrInvalidCommand)
	case a.Config.Num != shard.InUse:
		return fmt.Errorf("%w: groups can only use configuration %d, not %d", ErrInvalidCommand, shard.InUse, a.Config.Num)
	case len(a.Config.Groups) == 0:
		return fmt.Errorf("%w: configuration %d has no groups", ErrInvalidCommand, a.Config.Num)
	}
	if err := a.Config.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCommand, err)
	}
	return nil
}

// ReadOnly reports whether c changes nothing.
func (c Command) ReadOnly() bool { return c.Adopt == nil && c.KV.Op == kv.OpGet }

// MarshalBinary encodes a valid command.
func (c Command) MarshalBinary() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Adopt == nil {
		data, err := c.KV.MarshalBinary()
		return append([]byte{formatKV}, data...), err
	}
	data, err := c.Adopt.Config.MarshalBinary()
	return append(binary.AppendUvarint([]byte{formatAdopt}, uint64(c.Adopt.Group)), data...), err
}

// UnmarshalBinary decodes a command produced by MarshalBinary and validates
// it. The decoded command does not share memory with data.
func (c *Command) UnmarshalBinary(data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("%w: no data", ErrInvalidCommand)
	}
	var cmd Command
	switch data[0] {
	case formatKV:
		if err := cmd.KV.UnmarshalBinary(data[1:]); err != nil {
			return err
		}
	case formatAdopt:
		id, n := binary.Uvarint(data[1:])
		if n <= 0 {
			return fmt.Errorf("%w: missing or malformed group ID", ErrInvalidCommand)
		}
		cmd.Adopt = &Adoption{Group: shard.GroupID(id)}
		if err := cmd.Adopt.Config.UnmarshalBinary(data[1+n:]); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidCommand, err)
		}
	default:
		return fmt.Errorf("%w: unknown format %#x: not a command of a data group", ErrInvalidCommand, data[0])
	}
	if err := cmd.Validate(); err != nil {
		return err
	}
	*c = cmd
	return nil
}
