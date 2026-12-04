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
	default:
		return fmt.Sprintf("Op(%d)", uint8(o))
	}
}

// Size limits for keys and values, in bytes.
const (
	MaxKeySize   = 4 << 10 // 4 KiB
	MaxValueSize = 1 << 20 // 1 MiB
)

// formatVersion is the first byte of every encoded command. A future layout
// change gets a new version number, so old and new encodings can never be
// mistaken for each other.
const formatVersion = 1

// ErrInvalidCommand is returned (wrapped) for commands that break the rules
// in Validate and for bytes that are not a valid encoded command.
var ErrInvalidCommand = errors.New("kv: invalid command")

// Command is one operation on the key-value map. Commands are what gets
// stored in the log: today in the single-node write-ahead log, later as the
// payload of Raft log entries.
//
// Encoded layout (version 1), produced by MarshalBinary:
//
//	version   1 byte    always 1
//	op        1 byte    1=PUT, 2=GET, 3=DELETE
//	keyLen    uvarint
//	key       keyLen bytes
//	valueLen  uvarint   always 0 for GET and DELETE
//	value     valueLen bytes
type Command struct {
	Op    Op
	Key   string
	Value []byte
}

// Validate reports whether c is a well-formed command: a known Op, a
// non-empty key within MaxKeySize, a value within MaxValueSize, and no value
// at all for GET and DELETE.
func (c Command) Validate() error {
	switch c.Op {
	case OpPut:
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
	return nil
}

// MarshalBinary encodes a valid command. It returns an error wrapping
// ErrInvalidCommand if c fails Validate, so invalid commands never reach the
// log.
func (c Command) MarshalBinary() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	buf := make([]byte, 0, 2+2*binary.MaxVarintLen64+len(c.Key)+len(c.Value))
	buf = append(buf, formatVersion, byte(c.Op))
	buf = binary.AppendUvarint(buf, uint64(len(c.Key)))
	buf = append(buf, c.Key...)
	buf = binary.AppendUvarint(buf, uint64(len(c.Value)))
	buf = append(buf, c.Value...)
	return buf, nil
}

// UnmarshalBinary decodes a command produced by MarshalBinary and validates
// it. The decoded command does not share memory with data. An empty value
// decodes as nil.
func (c *Command) UnmarshalBinary(data []byte) error {
	if len(data) < 2 {
		return fmt.Errorf("%w: %d bytes is too short", ErrInvalidCommand, len(data))
	}
	if data[0] != formatVersion {
		return fmt.Errorf("%w: unsupported format version %d", ErrInvalidCommand, data[0])
	}
	op := Op(data[1])
	key, rest, err := readField(data[2:], MaxKeySize, "key")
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

	cmd := Command{Op: op, Key: string(key)}
	if len(value) > 0 {
		cmd.Value = append([]byte(nil), value...)
	}
	if err := cmd.Validate(); err != nil {
		return err
	}
	*c = cmd
	return nil
}

// readField reads a uvarint length followed by that many bytes. It returns
// the field (sharing memory with b) and the bytes after it.
func readField(b []byte, limit int, name string) (field, rest []byte, err error) {
	n, size := binary.Uvarint(b)
	if size <= 0 {
		return nil, nil, fmt.Errorf("%w: missing or malformed %s length", ErrInvalidCommand, name)
	}
	b = b[size:]
	if n > uint64(limit) {
		return nil, nil, fmt.Errorf("%w: %s length %d exceeds limit %d", ErrInvalidCommand, name, n, limit)
	}
	if n > uint64(len(b)) {
		return nil, nil, fmt.Errorf("%w: %s needs %d bytes, only %d left", ErrInvalidCommand, name, n, len(b))
	}
	return b[:n], b[n:], nil
}
