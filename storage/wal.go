package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// A WAL file is a sequence of records. Each record is laid out as:
//
//	+-----------------+-----------------+----------------------+
//	| length (4 B LE) | CRC-32C (4 B LE)| data (length bytes)  |
//	+-----------------+-----------------+----------------------+
//
// The checksum covers the length field and the data. Covering the length
// means a zero-filled region (which file systems can leave behind after a
// crash) never parses as a valid empty record, and a damaged length is caught
// even when it happens to point at plausible data.

// headerSize is the size of a record header: length plus checksum.
const headerSize = 8

// MaxRecordSize is the largest record payload, in bytes, the WAL accepts.
// During recovery a header that claims more than this is treated as
// corruption, so a damaged length field can never trigger a huge allocation.
const MaxRecordSize = 16 << 20 // 16 MiB

// readBufferSize is the read-ahead buffer used while scanning the log.
const readBufferSize = 64 << 10

// castagnoli is the CRC-32C table. CRC-32C detects more error patterns than
// the IEEE polynomial and is hardware-accelerated on amd64 and arm64.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrClosed is returned by operations on a WAL after Close.
	ErrClosed = errors.New("storage: WAL is closed")

	// ErrNotRead is returned by Append when ReadAll has not completed yet.
	// Appending first could place new records after a damaged tail, where
	// recovery would never reach them.
	ErrNotRead = errors.New("storage: ReadAll must succeed before Append")

	// ErrLocked is returned by Open when another open WAL (in this or
	// another process) already holds the file.
	ErrLocked = errors.New("storage: WAL is already open elsewhere")

	// ErrRecordTooLarge is returned by Append for a record longer than
	// MaxRecordSize.
	ErrRecordTooLarge = errors.New("storage: record exceeds MaxRecordSize")
)

// Recovery describes what the most recent ReadAll found in the file.
type Recovery struct {
	// Records is the number of valid records ReadAll returned.
	Records int
	// ValidBytes is the length of the valid prefix of the file. It is also
	// the file size after ReadAll.
	ValidBytes int64
	// TruncatedBytes is how many bytes after the valid prefix were damaged
	// or incomplete and were cut off. Zero means the file ended cleanly.
	TruncatedBytes int64
	// Reason explains why the tail was cut off. Empty when TruncatedBytes
	// is zero.
	Reason string
}

// WAL is an append-only write-ahead log of opaque records stored in a single
// file. Every Append is durable (fsynced) before it returns.
//
// Lifecycle: Open the file, call ReadAll to get the existing records (this
// also cuts off any damaged tail), then Append. Close when done. A WAL is
// safe for concurrent use by multiple goroutines.
//
// The WAL does not interpret records. Callers encode their own record types
// in the payload, so the same WAL can hold key-value commands today and Raft
// log entries plus HardState later. Appending several records in one call
// costs a single fsync, and if a crash interrupts that call, recovery keeps a
// prefix of the batch: never a later record without the earlier ones.
type WAL struct {
	path string

	mu       sync.Mutex
	f        *os.File
	size     int64 // offset of the next record; valid once read is true
	read     bool  // ReadAll has succeeded
	closed   bool
	err      error // sticky: set when a write or fsync fails
	recovery Recovery
}

// Open opens the WAL file at path, creating it if it does not exist. The
// parent directory must already exist. The file is locked so that a second
// Open of the same file fails with ErrLocked until this WAL is closed (or its
// process exits, including by crashing).
//
// The returned WAL is not ready for Append until ReadAll has succeeded.
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("storage: open WAL: %w", err)
	}
	if err := lockFile(f); err != nil {
		f.Close()
		if errors.Is(err, ErrLocked) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		return nil, fmt.Errorf("storage: lock WAL %s: %w", path, err)
	}
	// Make sure the file's directory entry is durable. Fsyncing the file
	// alone does not guarantee that a newly created file survives a power
	// failure. Doing it on every Open (not only on create) also covers a
	// previous run that crashed after creating the file but before syncing.
	if err := SyncDir(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, fmt.Errorf("storage: sync directory of WAL %s: %w", path, err)
	}
	return &WAL{path: path, f: f}, nil
}

// ReadAll returns every valid record in the file, in the order they were
// appended. Reading stops at the first record that is incomplete (a
// half-written tail from a crash) or fails its checksum. That record and
// everything after it are cut off the file and fsynced away, so new appends
// start right after the last valid record. Recovery reports what was cut.
//
// Note that a damaged record in the middle of the file is treated the same
// way as a damaged tail: it and all records after it are dropped.
//
// A damaged file is not an error. ReadAll returns an error only when the
// file cannot be read, truncated or synced.
func (w *WAL) ReadAll() ([][]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	if w.err != nil {
		return nil, w.err
	}

	info, err := w.f.Stat()
	if err != nil {
		return nil, fmt.Errorf("storage: stat WAL %s: %w", w.path, err)
	}
	size := info.Size()

	records, valid, reason, err := scan(w.f, size)
	if err != nil {
		return nil, fmt.Errorf("storage: read WAL %s: %w", w.path, err)
	}

	rec := Recovery{Records: len(records), ValidBytes: valid}
	if valid < size {
		if err := w.f.Truncate(valid); err != nil {
			return nil, fmt.Errorf("storage: truncate WAL %s: %w", w.path, err)
		}
		if err := w.f.Sync(); err != nil {
			return nil, fmt.Errorf("storage: sync WAL %s after truncate: %w", w.path, err)
		}
		rec.TruncatedBytes = size - valid
		rec.Reason = reason
	}

	w.size = valid
	w.read = true
	w.recovery = rec
	return records, nil
}

// Recovery reports what the most recent ReadAll found. It returns the zero
// value before ReadAll has run.
func (w *WAL) Recovery() Recovery {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.recovery
}

// Append writes records to the end of the log and fsyncs the file before
// returning. All records in one call share a single write and fsync. A nil
// error means every record is durable.
//
// If a write or fsync fails, the WAL stops accepting appends and every later
// Append returns the same error: after a failed fsync the operating system
// may have dropped the data, so the only safe recovery is to reopen the file
// and run ReadAll.
func (w *WAL) Append(records ...[]byte) error {
	total := 0
	for i, r := range records {
		if len(r) > MaxRecordSize {
			return fmt.Errorf("%w: record %d is %d bytes (limit %d)",
				ErrRecordTooLarge, i, len(r), MaxRecordSize)
		}
		total += headerSize + len(r)
	}
	// Encode and checksum outside the lock so concurrent callers overlap
	// this CPU work with each other's fsyncs.
	buf := make([]byte, total)
	for pos, i := 0, 0; i < len(records); i++ {
		pos += encodeRecord(buf[pos:], records[i])
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.closed:
		return ErrClosed
	case w.err != nil:
		return w.err
	case !w.read:
		return ErrNotRead
	}
	if total == 0 {
		return nil
	}

	if _, err := w.f.WriteAt(buf, w.size); err != nil {
		w.err = fmt.Errorf("storage: WAL %s failed: write: %w", w.path, err)
		return w.err
	}
	if err := w.f.Sync(); err != nil {
		w.err = fmt.Errorf("storage: WAL %s failed: fsync: %w", w.path, err)
		return w.err
	}
	w.size += int64(total)
	return nil
}

// Size returns the WAL file's size in bytes, once ReadAll has run.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Close releases the file and its lock. Every successful Append is already
// durable, so Close does not need to flush anything. Calling Close twice
// returns ErrClosed.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	w.closed = true
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("storage: close WAL %s: %w", w.path, err)
	}
	return nil
}

// encodeRecord writes data as one framed record (header plus payload) at the
// start of dst and returns the number of bytes written. dst must have room
// for headerSize+len(data) bytes.
func encodeRecord(dst, data []byte) int {
	binary.LittleEndian.PutUint32(dst[0:4], uint32(len(data)))
	binary.LittleEndian.PutUint32(dst[4:8], checksum(dst[0:4], data))
	copy(dst[headerSize:], data)
	return headerSize + len(data)
}

// checksum returns the CRC-32C of the length field followed by the data.
func checksum(lengthField, data []byte) uint32 {
	return crc32.Update(crc32.Update(0, castagnoli, lengthField), castagnoli, data)
}

// scan reads records from the first size bytes of r. It returns the valid
// records, the length of the valid prefix and, if the prefix is shorter than
// size, a human-readable reason. An error means the bytes could not be read
// at all, which is different from finding damaged bytes.
func scan(r io.ReaderAt, size int64) (records [][]byte, valid int64, reason string, err error) {
	br := bufio.NewReaderSize(io.NewSectionReader(r, 0, size), readBufferSize)
	var hdr [headerSize]byte
	var off int64
	for off < size {
		remaining := size - off
		if remaining < headerSize {
			return records, off, fmt.Sprintf(
				"incomplete header at offset %d: %d of %d bytes present",
				off, remaining, headerSize), nil
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return nil, 0, "", fmt.Errorf("header at offset %d: %w", off, err)
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		want := binary.LittleEndian.Uint32(hdr[4:8])

		if n > MaxRecordSize {
			return records, off, fmt.Sprintf(
				"record at offset %d claims %d bytes, over the %d-byte limit",
				off, n, MaxRecordSize), nil
		}
		if present := remaining - headerSize; int64(n) > present {
			return records, off, fmt.Sprintf(
				"incomplete record at offset %d: %d of %d data bytes present",
				off, present, n), nil
		}

		data := make([]byte, n)
		if _, err := io.ReadFull(br, data); err != nil {
			return nil, 0, "", fmt.Errorf("record at offset %d: %w", off, err)
		}
		if checksum(hdr[0:4], data) != want {
			return records, off, fmt.Sprintf(
				"checksum mismatch in record at offset %d", off), nil
		}

		records = append(records, data)
		off += headerSize + int64(n)
	}
	return records, off, "", nil
}
