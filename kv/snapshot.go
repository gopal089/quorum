package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// ErrBadSnapshot is returned (wrapped) by Restore for data that is not a
// snapshot made by Snapshot.
var ErrBadSnapshot = errors.New("kv: bad snapshot")

// snapshotMagic starts every snapshot, followed by the format version.
const (
	snapshotMagic   = "QKV"
	snapshotVersion = 1
)

// Kinds of saved session errors. A session's error is part of the state
// (a retried request must get the same error back), so a snapshot keeps it.
const (
	errNone    byte = 0
	errInvalid byte = 1 // wraps ErrInvalidCommand
	errOther   byte = 2
)

// Snapshot returns the store's whole state, the data and the session table,
// encoded so that Restore rebuilds exactly the same state: same Hash, same
// answers to every later command. Keys and clients are written in sorted
// order, so equal states give equal bytes.
//
// Layout (all numbers uvarints):
//
//	"QKV" version
//	count, then per key:    key length, key, value length, value
//	count, then per client: id, seq, flags, value length, value,
//	                        error kind, error length, error text
func (s *Store) Snapshot() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := append([]byte(snapshotMagic), snapshotVersion)
	b = binary.AppendUvarint(b, uint64(len(s.data)))
	for _, k := range slices.Sorted(maps.Keys(s.data)) {
		b = appendField(b, []byte(k))
		b = appendField(b, s.data[k])
	}
	b = binary.AppendUvarint(b, uint64(len(s.sessions)))
	for _, id := range slices.Sorted(maps.Keys(s.sessions)) {
		sess := s.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, sess.seq)
		var flags byte
		if sess.result.Found {
			flags |= 1
		}
		if sess.result.Value != nil {
			flags |= 2 // keep nil and empty apart, as the live store does
		}
		b = append(b, flags)
		b = appendField(b, sess.result.Value)
		switch {
		case sess.err == nil:
			b = append(b, errNone)
			b = appendField(b, nil)
		case errors.Is(sess.err, ErrInvalidCommand):
			b = append(b, errInvalid)
			b = appendField(b, []byte(sess.err.Error()))
		default:
			b = append(b, errOther)
			b = appendField(b, []byte(sess.err.Error()))
		}
	}
	return b
}

// Restore replaces the store's whole state with a snapshot made by
// Snapshot. On error the store is left unchanged.
func (s *Store) Restore(snapshot []byte) error {
	data, sessions, err := decodeSnapshot(snapshot)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data, s.sessions = data, sessions
	return nil
}

func decodeSnapshot(b []byte) (map[string][]byte, map[uint64]session, error) {
	if len(b) < len(snapshotMagic)+1 || string(b[:len(snapshotMagic)]) != snapshotMagic {
		return nil, nil, fmt.Errorf("%w: missing header", ErrBadSnapshot)
	}
	if v := b[len(snapshotMagic)]; v != snapshotVersion {
		return nil, nil, fmt.Errorf("%w: unknown version %d", ErrBadSnapshot, v)
	}
	d := snapDecoder{b: b[len(snapshotMagic)+1:]}

	n := d.count("keys")
	data := make(map[string][]byte, min(n, 1<<16))
	for range n {
		k := d.field("key", MaxKeySize)
		v := d.field("value", MaxValueSize)
		if d.err != nil {
			break
		}
		if len(k) == 0 {
			d.fail("empty key")
			break
		}
		if _, dup := data[string(k)]; dup {
			d.fail(fmt.Sprintf("key %q appears twice", k))
			break
		}
		data[string(k)] = bytes.Clone(nonNil(v))
	}

	n = d.count("sessions")
	sessions := make(map[uint64]session, min(n, 1<<16))
	for range n {
		id := d.uvarint("client id")
		var sess session
		sess.seq = d.uvarint("sequence number")
		flags := d.byte("flags")
		value := d.field("result value", MaxValueSize)
		kind := d.byte("error kind")
		text := d.field("error text", 1<<16)
		if d.err != nil {
			break
		}
		sess.result.Found = flags&1 != 0
		if flags&2 != 0 {
			sess.result.Value = bytes.Clone(nonNil(value))
		}
		switch kind {
		case errNone:
		case errInvalid:
			sess.err = &savedError{text: string(text), base: ErrInvalidCommand}
		case errOther:
			sess.err = &savedError{text: string(text)}
		default:
			d.fail(fmt.Sprintf("unknown error kind %d", kind))
		}
		if _, dup := sessions[id]; dup || id == 0 {
			d.fail(fmt.Sprintf("bad or repeated client id %d", id))
		}
		if d.err != nil {
			break
		}
		sessions[id] = sess
	}
	if d.err == nil && len(d.b) != 0 {
		d.fail(fmt.Sprintf("%d extra bytes at the end", len(d.b)))
	}
	if d.err != nil {
		return nil, nil, d.err
	}
	return data, sessions, nil
}

// savedError is a session error restored from a snapshot: the same text,
// and the same sentinel for errors.Is.
type savedError struct {
	text string
	base error
}

func (e *savedError) Error() string { return e.text }
func (e *savedError) Unwrap() error { return e.base }

func appendField(b, field []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(field)))
	return append(b, field...)
}

// snapDecoder reads a snapshot, remembering the first error.
type snapDecoder struct {
	b   []byte
	err error
}

func (d *snapDecoder) fail(why string) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", ErrBadSnapshot, why)
	}
}

func (d *snapDecoder) uvarint(name string) uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail("malformed " + name)
		return 0
	}
	d.b = d.b[n:]
	return v
}

// count reads a number of items; each needs at least two bytes, which
// bounds it by what is left.
func (d *snapDecoder) count(name string) uint64 {
	n := d.uvarint(name + " count")
	if n > uint64(len(d.b)) {
		d.fail(fmt.Sprintf("%s count %d is larger than the data", name, n))
		return 0
	}
	return n
}

func (d *snapDecoder) byte(name string) byte {
	if d.err != nil {
		return 0
	}
	if len(d.b) == 0 {
		d.fail("missing " + name)
		return 0
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c
}

func (d *snapDecoder) field(name string, limit int) []byte {
	n := d.uvarint(name + " length")
	if d.err != nil {
		return nil
	}
	if n > uint64(limit) || n > uint64(len(d.b)) {
		d.fail(fmt.Sprintf("%s length %d is too large", name, n))
		return nil
	}
	f := d.b[:n]
	d.b = d.b[n:]
	return f
}
