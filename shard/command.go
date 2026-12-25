package shard

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// Op is what a Command asks the shard controller to do.
type Op uint8

const (
	// OpJoin adds groups and gives them their share of the shards.
	OpJoin Op = 1
	// OpLeave removes a group and gives its shards to the others.
	OpLeave Op = 2
	// OpQuery reads a configuration.
	OpQuery Op = 3
	// OpFinish records that a group has finished a configuration: every
	// shard that had to move to it or away from it has moved. The group
	// reports this itself.
	OpFinish Op = 4
	// OpGroups reads how far every group has come.
	OpGroups Op = 5
)

// String returns the operation's name, such as "JOIN".
func (o Op) String() string {
	switch o {
	case OpJoin:
		return "JOIN"
	case OpLeave:
		return "LEAVE"
	case OpQuery:
		return "QUERY"
	case OpFinish:
		return "FINISH"
	case OpGroups:
		return "GROUPS"
	default:
		return fmt.Sprintf("Op(%d)", uint8(o))
	}
}

// Latest is the configuration number that asks a Query for the newest
// configuration, whatever its number is.
const Latest uint64 = math.MaxUint64

// Limits on what a JOIN can add.
const (
	MaxJoin        = Count // groups in one JOIN; more could not all own a shard
	MaxServers     = 99    // servers in a group
	MaxServerBytes = 255   // length of one server's address
)

// commandFormat is the first byte of every encoded command. No other kind
// of command starts with it (see kv.Command and group.Command), so a node
// that is started on another service's log notices at once. A change of
// layout gets a new byte.
const commandFormat = 'S'

// ErrInvalidCommand is returned (wrapped) for commands that break the rules
// in Validate and for bytes that are not a valid encoded command.
var ErrInvalidCommand = errors.New("shard: invalid command")

// Command is one request to the shard controller. JOIN, LEAVE and FINISH
// become entries in the Raft log.
//
// ClientID and Seq make retries safe, as for the key-value store (package
// kv): a client picks a random ID, numbers its requests 1, 2, 3, ... and
// resends a request with the same number until it gets an answer. The
// controller carries out each number once. JOIN and LEAVE must have both:
// without them a retried JOIN could bring back a group that someone else
// has removed in the meantime. A FINISH needs neither: to record the same
// thing twice changes nothing.
//
// Encoded layout, produced by MarshalBinary (all numbers are uvarints):
//
//	format    1 byte    'S'
//	op        1 byte    1=JOIN, 2=LEAVE, 3=QUERY, 4=FINISH, 5=GROUPS
//	clientID
//	seq
//	groups    JOIN: how many, then for each one its ID, the number of its
//	          servers, and each server's length and bytes
//	group     LEAVE and FINISH
//	num       QUERY and FINISH
type Command struct {
	Op Op
	// Groups are the groups that a JOIN adds, each with the addresses of its
	// servers. They all come with the same new configuration.
	Groups map[GroupID][]string
	// Group is the group that a LEAVE removes, or that a FINISH is about.
	Group GroupID
	// Num is the number of the configuration that a QUERY reads, or Latest,
	// or of the one that the group of a FINISH has finished.
	Num uint64

	ClientID uint64
	Seq      uint64
}

// Validate reports whether c is well formed: a known Op, exactly the fields
// that Op uses, and for JOIN and LEAVE a client ID and a sequence number.
func (c Command) Validate() error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s: %w", ErrInvalidCommand, c.Op, fmt.Errorf(format, args...))
	}
	switch c.Op {
	case OpJoin:
		if len(c.Groups) == 0 || len(c.Groups) > MaxJoin {
			return fail("it must add 1 to %d groups, got %d", MaxJoin, len(c.Groups))
		}
		if err := validateGroups(c.Groups); err != nil {
			return fail("%w", err)
		}
		if c.Group != NoGroup {
			return fail("it must not carry a group to remove")
		}
	case OpLeave:
		if c.Group == NoGroup {
			return fail("no group given")
		}
		if len(c.Groups) != 0 {
			return fail("it must not carry groups to add")
		}
	case OpQuery, OpGroups:
		if c.Group != NoGroup || len(c.Groups) != 0 {
			return fail("it must not carry a group")
		}
	case OpFinish:
		if c.Group == NoGroup || c.Num == 0 {
			return fail("it needs a group and the configuration that the group has finished")
		}
		if len(c.Groups) != 0 {
			return fail("it must not carry groups to add")
		}
	default:
		return fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, uint8(c.Op))
	}
	if c.Num != 0 && c.Op != OpQuery && c.Op != OpFinish {
		return fail("it must not carry a configuration number")
	}
	if (c.Op == OpJoin || c.Op == OpLeave) && (c.ClientID == 0 || c.Seq == 0) {
		return fail("it needs a client ID and a sequence number, so that a retry can be recognised")
	}
	return nil
}

// validateGroups reports what is wrong with a set of groups: an impossible
// ID, bad servers, or a server that is in two of the groups. A server can
// only be in one, because it is part of one group's Raft cluster.
func validateGroups(groups map[GroupID][]string) error {
	owner := make(map[string]GroupID)
	for _, id := range byID(groups) {
		if err := validateGroup(id, groups[id]); err != nil {
			return err
		}
		for _, s := range groups[id] {
			if other, ok := owner[s]; ok {
				return fmt.Errorf("server %q is listed in two groups, %d and %d", s, other, id)
			}
			owner[s] = id
		}
	}
	return nil
}

// validateGroup reports what is wrong with a group's ID or servers.
func validateGroup(id GroupID, servers []string) error {
	if id == NoGroup {
		return errors.New("group ID 0 is reserved: it means nobody")
	}
	if len(servers) == 0 || len(servers) > MaxServers {
		return fmt.Errorf("a group needs 1 to %d servers, got %d", MaxServers, len(servers))
	}
	for i, s := range servers {
		if s == "" || len(s) > MaxServerBytes {
			return fmt.Errorf("a server's address must have 1 to %d bytes, got %d", MaxServerBytes, len(s))
		}
		if slices.Contains(servers[:i], s) {
			return fmt.Errorf("server %q is listed twice", s)
		}
	}
	return nil
}

// ReadOnly reports whether c changes nothing.
func (c Command) ReadOnly() bool { return c.Op == OpQuery || c.Op == OpGroups }

// String describes c in a few words, such as "join(g3, g4)", "leave(g3)",
// "query(latest)" or "finish(g3, 7)".
func (c Command) String() string {
	op := strings.ToLower(c.Op.String())
	switch {
	case c.Op == OpJoin:
		names := make([]string, 0, len(c.Groups))
		for _, id := range byID(c.Groups) {
			names = append(names, fmt.Sprintf("g%d", id))
		}
		return fmt.Sprintf("%s(%s)", op, strings.Join(names, ", "))
	case c.Op == OpFinish:
		return fmt.Sprintf("%s(g%d, %d)", op, c.Group, c.Num)
	case c.Op == OpGroups:
		return op + "()"
	case c.Op != OpQuery:
		return fmt.Sprintf("%s(g%d)", op, c.Group)
	case c.Num == Latest:
		return op + "(latest)"
	default:
		return fmt.Sprintf("%s(%d)", op, c.Num)
	}
}

// MarshalBinary encodes a valid command. It returns an error wrapping
// ErrInvalidCommand if c fails Validate, so invalid commands never reach
// the log.
func (c Command) MarshalBinary() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	b := []byte{commandFormat, byte(c.Op)}
	b = binary.AppendUvarint(b, c.ClientID)
	b = binary.AppendUvarint(b, c.Seq)
	switch c.Op {
	case OpJoin:
		b = appendGroups(b, c.Groups)
	case OpLeave:
		b = binary.AppendUvarint(b, uint64(c.Group))
	case OpQuery:
		b = binary.AppendUvarint(b, c.Num)
	case OpFinish:
		b = binary.AppendUvarint(b, uint64(c.Group))
		b = binary.AppendUvarint(b, c.Num)
	}
	return b, nil
}

// UnmarshalBinary decodes a command produced by MarshalBinary and validates
// it. The decoded command does not share memory with data.
func (c *Command) UnmarshalBinary(data []byte) error {
	d := decoder{b: data, bad: ErrInvalidCommand}
	if f := d.byte("format"); d.err == nil && f != commandFormat {
		return fmt.Errorf("%w: unknown format %#x: not a command of the shard controller", ErrInvalidCommand, f)
	}
	var cmd Command
	cmd.Op = Op(d.byte("op"))
	cmd.ClientID = d.uvarint("client ID")
	cmd.Seq = d.uvarint("sequence number")
	switch cmd.Op {
	case OpJoin:
		cmd.Groups = d.groups()
	case OpLeave:
		cmd.Group = GroupID(d.uvarint("group"))
	case OpQuery:
		cmd.Num = d.uvarint("configuration number")
	case OpFinish:
		cmd.Group = GroupID(d.uvarint("group"))
		cmd.Num = d.uvarint("configuration number")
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
