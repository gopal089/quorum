package group

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// ErrBadSnapshot is returned (wrapped) by Restore for data that is not a
// snapshot made by Snapshot.
var ErrBadSnapshot = errors.New("group: bad snapshot")

// snapshotMagic starts every snapshot, followed by the format version.
const (
	snapshotMagic   = "QSG"
	snapshotVersion = 2 // 1 was used while groups could not move shards
)

// Snapshot returns the whole state, encoded so that Restore rebuilds exactly
// the same one. That includes the shards that are on the move, however far
// they are: a server that starts from a snapshot goes on where it was. Equal
// states give equal bytes.
//
// Layout (all numbers are uvarints):
//
//	"QSG" version
//	the group's ID
//	the length and bytes of the encoded configuration
//	count, then for each shard that is not absent, in order of their numbers:
//	        number, phase (1 byte), then
//	        serving, leaving, stopped: length and bytes of its key-value
//	                store's snapshot
//	        arriving: the group it comes from, the fingerprint and length of
//	                all of it, and the length and bytes of what is here
func (s *State) Snapshot() []byte {
	b := append([]byte(snapshotMagic), snapshotVersion)
	b = s.appendHead(b)
	for i := range s.slots {
		sl := &s.slots[i]
		if sl.phase == absent {
			continue
		}
		b = append(binary.AppendUvarint(b, uint64(i)), byte(sl.phase))
		if sl.phase != arriving {
			b = appendBytes(b, sl.store.Snapshot())
			continue
		}
		b = appendBytes(sl.appendArrival(b), sl.data)
	}
	return b
}

// appendHead encodes the group, the configuration, and how many shards are
// not absent.
func (s *State) appendHead(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(s.id))
	cfg, _ := s.config.MarshalBinary() // never fails
	b = appendBytes(b, cfg)
	n := 0
	for i := range s.slots {
		if s.slots[i].phase != absent {
			n++
		}
	}
	return binary.AppendUvarint(b, uint64(n))
}

func (sl *slot) appendArrival(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(sl.from))
	b = binary.AppendUvarint(b, sl.sum)
	return binary.AppendUvarint(b, sl.total)
}

func appendBytes(b, data []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(data))), data...)
}

// Hash returns a fingerprint of the whole state. Two states that applied
// the same commands in the same order have the same hash.
func (s *State) Hash() uint64 {
	b := s.appendHead(nil)
	for i := range s.slots {
		sl := &s.slots[i]
		if sl.phase == absent {
			continue
		}
		b = append(b, byte(i), byte(sl.phase))
		if sl.phase == arriving {
			b = binary.LittleEndian.AppendUint64(sl.appendArrival(b), fingerprint(sl.data))
		} else {
			b = binary.LittleEndian.AppendUint64(b, sl.store.Hash())
		}
	}
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}

// Restore replaces the whole state with a snapshot made by Snapshot. On
// error the state is left as it was.
func (s *State) Restore(snapshot []byte) error {
	d := reader{b: snapshot, bad: ErrBadSnapshot}
	if head := d.bytes("the header", uint64(len(snapshotMagic))); d.err == nil && string(head) != snapshotMagic {
		d.fail("wrong header")
	}
	if v := d.byte("the version"); d.err == nil && v != snapshotVersion {
		d.fail("unknown version %d", v)
	}
	fresh := State{id: shard.GroupID(d.uvarint("group ID"))}
	cfg := d.bytes("the configuration", d.uvarint("length of the configuration"))
	if d.err != nil {
		return d.err
	}
	if err := fresh.config.UnmarshalBinary(cfg); err != nil {
		return fmt.Errorf("%w: %w", ErrBadSnapshot, err)
	}
	if (fresh.config.Num == 0) != (fresh.id == shard.NoGroup) {
		d.fail("group %d with configuration %d", fresh.id, fresh.config.Num)
	}
	next := uint64(0) // the lowest shard that can come next
	for range d.uvarint("number of shards") {
		i, p := d.uvarint("shard"), phase(d.byte("phase"))
		if d.err == nil && (i < next || i >= shard.Count) {
			d.fail("shard %d is not where it belongs", i)
		}
		if d.err != nil {
			return d.err
		}
		next = i + 1
		if err := d.slot(&fresh.slots[i], p); err != nil {
			return err
		}
	}
	if err := d.finish(); err != nil {
		return err
	}
	// A group has a shard, or waits for it, exactly if the configuration gives
	// it to the group, or if it has to hand it over. (Planted bug (h) does not
	// care about that.)
	for i, owner := range fresh.config.Shards {
		p := fresh.slots[i].phase
		ours := fresh.id != shard.NoGroup && owner == fresh.id
		if ours != (p == serving || p == arriving) && !s.bugs.Has(bugs.ServeUnowned) {
			return fmt.Errorf("%w: group %d has shard %d in phase %d, but it belongs to group %d", ErrBadSnapshot, fresh.id, i, p, owner)
		}
	}
	s.id, s.config, s.slots = fresh.id, fresh.config, fresh.slots
	s.version++
	return nil
}

// slot reads one shard.
func (d *reader) slot(sl *slot, p phase) error {
	sl.phase = p
	switch p {
	case serving, leaving, stopped:
		data := d.bytes("a shard", d.uvarint("length of a shard"))
		sl.store = kv.NewStore()
		if d.err == nil {
			if err := sl.store.Restore(data); err != nil {
				return fmt.Errorf("%w: %w", ErrBadSnapshot, err)
			}
		}
	case arriving:
		sl.from = shard.GroupID(d.uvarint("old owner"))
		sl.sum, sl.total = d.uvarint("fingerprint"), d.uvarint("total")
		sl.data = bytes.Clone(d.bytes("an arriving shard", d.uvarint("length of an arriving shard")))
		if d.err == nil && (sl.from == shard.NoGroup || uint64(len(sl.data)) >= max(sl.total, 1)) {
			d.fail("%d of %d bytes from group %d", len(sl.data), sl.total, sl.from)
		}
	default:
		d.fail("unknown phase %d", p)
	}
	return d.err
}
