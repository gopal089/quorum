package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Op is the kind of operation a Command performs.
type Op uint8

const (
	// OpPut sets Key to Value, creating the key or replacing its value.
	OpPut Op = 1
	// OpGet reads the value of Key.
	OpGet Op = 2
	// OpDelete removes Key. Deleting a missing key is not an error.
	OpDelete Op = 3
	// OpAppend adds Value to the end of Key's value, creating the key if it
	// does not exist. Unlike PUT, applying it twice is visible, which makes
	// it the operation that proves exactly-once execution.
	OpAppend Op = 4
)

// String returns the operation name, such as "PUT".
func (o Op) String() string {
	switch o {
	case OpPut:
		return "PUT"
	case OpGet:
		return "GET"
	case OpDelete:
		return "DELETE"
	case OpAppend:
		return "APPEND"
	default:
		return fmt.Sprintf("Op(%d)", uint8(o))
	}
}

// Size limits for keys and values, in bytes.
const (
	MaxKeySize   = 4 << 10 // 4 KiB
	MaxValueSize = 1 << 20 // 1 MiB
)

// Encoding versions: the first byte of every encoded command. A layout
// change gets a new version number, so old and new encodings can never be
// mistaken for each other.
const (
	formatV1 = 1 // op, key, value
	formatV2 = 2 // op, client ID, sequence number, key, value
)

// ErrInvalidCommand is returned (wrapped) for commands that break the rules
// in Validate and for bytes that are not a valid encoded command.
var ErrInvalidCommand = errors.New("kv: invalid command")

// Command is one operation on the key-value map. Commands are what gets
// stored in the replicated log, as the data of Raft entries.
//
// ClientID and Seq make retries safe (exactly-once execution, Raft
// dissertation section 6.3): a client picks a random non-zero ID, numbers
// its requests 1, 2, 3, ... and resends a request with the same number
// until it gets an answer. The Store remembers the last number and result
// for each client and answers a repeat from memory instead of running it
// again. A ClientID of 0 opts out: such commands are applied every time
// they appear in the log.
//
// Encoded layout, produced by MarshalBinary:
//
//	version   1 byte    1 without a client ID, 2 with one
//	op        1 byte    1=PUT, 2=GET, 3=DELETE, 4=APPEND
//	clientID  uvarint   version 2 only
//	seq       uvarint   version 2 only
//	keyLen    uvarint
//	key       keyLen bytes
//	valueLen  uvarint   always 0 for GET and DELETE
//	value     valueLen bytes
type Command struct {
	Op       Op
	Key      string
	Value    []byte
	ClientID uint64
	Seq      uint64
}

// Validate reports whether c is a well-formed command: a known Op, a
// non-empty key within MaxKeySize, a value within MaxValueSize (and no value
// at all for GET and DELETE), and a sequence number of at least 1 exactly
// when there is a client ID.
func (c Command) Validate() error {
	switch c.Op {
	case OpPut, OpAppend:
	case OpGet, OpDelete:
		if len(c.Value) != 0 {
			return fmt.Errorf("%w: %s must not carry a value", ErrInvalidCommand, c.Op)
		}
	default:
		return fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, uint8(c.Op))
	}
	if c.Key == "" {
		return fmt.Errorf("%w: empty key", ErrInvalidCommand)
	}
	if len(c.Key) > MaxKeySize {
		return fmt.Errorf("%w: key is %d bytes (limit %d)", ErrInvalidCommand, len(c.Key), MaxKeySize)
	}
	if len(c.Value) > MaxValueSize {
		return fmt.Errorf("%w: value is %d bytes (limit %d)", ErrInvalidCommand, len(c.Value), MaxValueSize)
	}
	if c.ClientID == 0 && c.Seq != 0 {
		return fmt.Errorf("%w: sequence number %d without a client ID", ErrInvalidCommand, c.Seq)
	}
	if c.ClientID != 0 && c.Seq == 0 {
		return fmt.Errorf("%w: client %d sent sequence number 0; numbering starts at 1", ErrInvalidCommand, c.ClientID)
	}
	return nil
}

// MarshalBinary encodes a valid command. It returns an error wrapping
// ErrInvalidCommand if c fails Validate, so invalid commands never reach the
// log. Commands without a client ID use the version 1 layout, byte for byte
// the same as before client IDs existed.
func (c Command) MarshalBinary() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	buf := make([]byte, 0, 2+4*binary.MaxVarintLen64+len(c.Key)+len(c.Value))
	if c.ClientID == 0 {
		buf = append(buf, formatV1, byte(c.Op))
	} else {
		buf = append(buf, formatV2, byte(c.Op))
		buf = binary.AppendUvarint(buf, c.ClientID)
		buf = binary.AppendUvarint(buf, c.Seq)
	}
	buf = binary.AppendUvarint(buf, uint64(len(c.Key)))
	buf = append(buf, c.Key...)
	buf = binary.AppendUvarint(buf, uint64(len(c.Value)))
	buf = append(buf, c.Value...)
	return buf, nil
}

// UnmarshalBinary decodes a command produced by MarshalBinary (either
// version) and validates it. The decoded command does not share memory with
// data. An empty value decodes as nil.
func (c *Command) UnmarshalBinary(data []byte) error {
	if len(data) < 2 {
		return fmt.Errorf("%w: %d bytes is too short", ErrInvalidCommand, len(data))
	}
	version, op, rest := data[0], Op(data[1]), data[2:]
	var cmd Command
	switch version {
	case formatV1:
	case formatV2:
		var err error
		if cmd.ClientID, rest, err = readUvarint(rest, "client ID"); err != nil {
			return err
		}
		if cmd.Seq, rest, err = readUvarint(rest, "sequence number"); err != nil {
			return err
		}
		if cmd.ClientID == 0 {
			return fmt.Errorf("%w: version 2 command with client ID 0", ErrInvalidCommand)
		}
	default:
		return fmt.Errorf("%w: unsupported format version %d", ErrInvalidCommand, version)
	}
	key, rest, err := readField(rest, MaxKeySize, "key")
	if err != nil {
		return err
	}
	value, rest, err := readField(rest, MaxValueSize, "value")
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return fmt.Errorf("%w: %d unexpected trailing bytes", ErrInvalidCommand, len(rest))
	}

	cmd.Op, cmd.Key = op, string(key)
	if len(value) > 0 {
		cmd.Value = append([]byte(nil), value...)
	}
	if err := cmd.Validate(); err != nil {
		return err
	}
	*c = cmd
	return nil
}

// readUvarint reads one uvarint and returns it with the bytes after it.
func readUvarint(b []byte, name string) (uint64, []byte, error) {
	v, size := binary.Uvarint(b)
	if size <= 0 {
		return 0, nil, fmt.Errorf("%w: missing or malformed %s", ErrInvalidCommand, name)
	}
	return v, b[size:], nil
}

// readField reads a uvarint length followed by that many bytes. It returns
// the field (sharing memory with b) and the bytes after it.
func readField(b []byte, limit int, name string) (field, rest []byte, err error) {
	n, b, err := readUvarint(b, name+" length")
	if err != nil {
		return nil, nil, err
	}
	if n > uint64(limit) {
		return nil, nil, fmt.Errorf("%w: %s length %d exceeds limit %d", ErrInvalidCommand, name, n, limit)
	}
	if n > uint64(len(b)) {
		return nil, nil, fmt.Errorf("%w: %s needs %d bytes, only %d left", ErrInvalidCommand, name, n, len(b))
	}
	return b[:n], b[n:], nil
}
