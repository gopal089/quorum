package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/gopal089/quorum/raft"
)

// ErrCorruptSnapshot is returned (wrapped) when a snapshot file fails its
// checksum or is not a snapshot at all. Unlike a torn WAL tail, a damaged
// snapshot cannot be cut off: the log entries it replaced are gone, so the
// node must not start.
var ErrCorruptSnapshot = errors.New("storage: snapshot file is corrupt")

// A snapshot file holds one raft.Snapshot:
//
//	+--------+---------+-----------+----------+-------------+------+-----------+
//	| "QSNP" | version | index (8) | term (8) | data length | data | CRC-32C   |
//	|  (4)   |   (1)   |           |          |     (8)     |      | (4)       |
//	+--------+---------+-----------+----------+-------------+------+-----------+
//
// Numbers are little-endian. The checksum covers everything before it.
const (
	snapshotFileMagic   = "QSNP"
	snapshotFileVersion = 1
	snapshotHeaderSize  = 4 + 1 + 8 + 8 + 8
)

// encodeSnapshotFile returns the bytes of a snapshot file for snap.
func encodeSnapshotFile(snap raft.Snapshot) []byte {
	b := make([]byte, 0, snapshotHeaderSize+len(snap.Data)+4)
	b = append(b, snapshotFileMagic...)
	b = append(b, snapshotFileVersion)
	b = binary.LittleEndian.AppendUint64(b, snap.Index)
	b = binary.LittleEndian.AppendUint64(b, snap.Term)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(snap.Data)))
	b = append(b, snap.Data...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

// decodeSnapshotFile parses and checks a snapshot file.
func decodeSnapshotFile(b []byte) (raft.Snapshot, error) {
	if len(b) < snapshotHeaderSize+4 || string(b[:4]) != snapshotFileMagic {
		return raft.Snapshot{}, errors.New("not a snapshot file")
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return raft.Snapshot{}, errors.New("checksum mismatch")
	}
	if v := b[4]; v != snapshotFileVersion {
		return raft.Snapshot{}, fmt.Errorf("unknown version %d", v)
	}
	snap := raft.Snapshot{
		Index: binary.LittleEndian.Uint64(b[5:]),
		Term:  binary.LittleEndian.Uint64(b[13:]),
	}
	if n := binary.LittleEndian.Uint64(b[21:]); n != uint64(len(body)-snapshotHeaderSize) {
		return raft.Snapshot{}, fmt.Errorf("data length %d does not match the file", n)
	}
	if snap.Index == 0 || snap.Term == 0 {
		return raft.Snapshot{}, fmt.Errorf("snapshot of entry %d in term %d", snap.Index, snap.Term)
	}
	snap.Data = body[snapshotHeaderSize:]
	return snap, nil
}

// readSnapshotFile loads the snapshot at path. A missing file means no
// snapshot: an empty Snapshot and no error.
func readSnapshotFile(path string) (raft.Snapshot, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return raft.Snapshot{}, nil
	}
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("storage: read snapshot: %w", err)
	}
	snap, err := decodeSnapshotFile(b)
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("%w: %s: %w", ErrCorruptSnapshot, path, err)
	}
	return snap, nil
}

// writeFileAtomic replaces the file at path with data so that a crash at
// any moment leaves either the old file or the new one, never a mix: the
// data goes to path+".tmp", which is fsynced, renamed over path, and then
// the directory is fsynced so the rename itself survives a power cut.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("storage: create %s: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("storage: write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("storage: fsync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("storage: close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("storage: rename %s: %w", tmp, err)
	}
	if err := SyncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("storage: sync directory of %s: %w", path, err)
	}
	return nil
}

// removeLeftover deletes a temporary file a crash may have left behind.
func removeLeftover(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("storage: remove leftover %s: %w", path, err)
	}
	return nil
}

// encodeRecords frames records as a WAL file's contents.
func encodeRecords(records [][]byte) ([]byte, error) {
	total := 0
	for i, r := range records {
		if len(r) > MaxRecordSize {
			return nil, fmt.Errorf("%w: record %d is %d bytes (limit %d)", ErrRecordTooLarge, i, len(r), MaxRecordSize)
		}
		total += headerSize + len(r)
	}
	buf := make([]byte, total)
	for pos, i := 0, 0; i < len(records); i++ {
		pos += encodeRecord(buf[pos:], records[i])
	}
	return buf, nil
}
