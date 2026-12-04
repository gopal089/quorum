package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// frame returns data encoded as one on-disk record.
func frame(data []byte) []byte {
	buf := make([]byte, headerSize+len(data))
	encodeRecord(buf, data)
	return buf
}

func bs(ss ...string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

func walPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "test.wal")
}

// mustOpen opens and reads the WAL at path, failing the test on any error.
func mustOpen(t *testing.T, path string) (*WAL, [][]byte) {
	t.Helper()
	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() }) // ErrClosed if the test closed it
	recs, err := w.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return w, recs
}

func mustAppend(t *testing.T, w *WAL, recs ...[]byte) {
	t.Helper()
	if err := w.Append(recs...); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func mustClose(t *testing.T, w *WAL) {
	t.Helper()
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	return info.Size()
}

func checkRecords(t *testing.T, got, want [][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records %q, want %d records %q", len(got), got, len(want), want)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestNewWALIsEmpty(t *testing.T) {
	path := walPath(t)
	w, recs := mustOpen(t, path)
	checkRecords(t, recs, nil)
	if got := w.Recovery(); got != (Recovery{}) {
		t.Errorf("Recovery() = %+v, want zero value", got)
	}
	if size := fileSize(t, path); size != 0 {
		t.Errorf("new WAL file is %d bytes, want 0", size)
	}
}

func TestAppendThenReadAllAfterReopen(t *testing.T) {
	path := walPath(t)
	w, _ := mustOpen(t, path)
	big := bytes.Repeat([]byte("x"), 10_000)
	mustAppend(t, w, []byte("a"))
	mustAppend(t, w, []byte("bb"))
	mustAppend(t, w, []byte{}) // empty records are allowed
	mustAppend(t, w, big)
	mustAppend(t, w, []byte("batch-1"), []byte("batch-2"), []byte("batch-3"))
	mustAppend(t, w) // appending nothing is a no-op
	mustClose(t, w)

	want := [][]byte{[]byte("a"), []byte("bb"), {}, big, []byte("batch-1"), []byte("batch-2"), []byte("batch-3")}
	w, recs := mustOpen(t, path)
	checkRecords(t, recs, want)

	wantRecovery := Recovery{Records: len(want), ValidBytes: fileSize(t, path)}
	if got := w.Recovery(); got != wantRecovery {
		t.Errorf("Recovery() = %+v, want %+v", got, wantRecovery)
	}
}

func TestDataSurvivesRepeatedReopens(t *testing.T) {
	path := walPath(t)
	var want [][]byte
	for round := range 5 {
		w, recs := mustOpen(t, path)
		checkRecords(t, recs, want)
		batch := bs(fmt.Sprintf("r%d-a", round), fmt.Sprintf("r%d-b", round))
		mustAppend(t, w, batch...)
		want = append(want, batch...)
		mustClose(t, w)
	}
	_, recs := mustOpen(t, path)
	checkRecords(t, recs, want)
}

// TestRecordFormat pins the on-disk layout. If this test fails, existing WAL
// files can no longer be read: change the format on purpose or not at all.
func TestRecordFormat(t *testing.T) {
	path := walPath(t)
	w, _ := mustOpen(t, path)
	mustAppend(t, w, []byte("hi"))
	mustClose(t, w)

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{
		0x02, 0x00, 0x00, 0x00, // length = 2, little-endian
		0x59, 0x72, 0x5a, 0x88, // CRC-32C of length bytes + "hi" = 0x885a7259
		'h', 'i',
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("file bytes = % x, want % x", got, want)
	}
}

func TestReadAllCutsOffDamagedTail(t *testing.T) {
	good := bs("first", "second", "third")
	// offsets[i] is where record i starts; offsets[len(good)] is the clean file size.
	offsets := []int64{0}
	for _, r := range good {
		offsets = append(offsets, offsets[len(offsets)-1]+int64(headerSize+len(r)))
	}
	last, middle := offsets[2], offsets[1]
	next := frame([]byte("a fourth record that was being written"))

	tests := []struct {
		name   string
		damage func(file []byte) []byte // gets a copy of the clean file
		keep   int                      // how many good records survive
		reason string                   // expected substring of Recovery.Reason
	}{
		{
			name:   "crash during header write",
			damage: func(b []byte) []byte { return append(b, next[:3]...) },
			keep:   3, reason: "incomplete header",
		},
		{
			name:   "crash after header, before data",
			damage: func(b []byte) []byte { return append(b, next[:headerSize]...) },
			keep:   3, reason: "incomplete record",
		},
		{
			name:   "crash halfway through data",
			damage: func(b []byte) []byte { return append(b, next[:len(next)/2]...) },
			keep:   3, reason: "incomplete record",
		},
		{
			name:   "file system zero-filled the tail",
			damage: func(b []byte) []byte { return append(b, make([]byte, 4096)...) },
			keep:   3, reason: "checksum mismatch",
		},
		{
			name: "garbage record with a wrong checksum",
			damage: func(b []byte) []byte {
				// length=3, checksum="junk", data="!!!"
				return append(b, "\x03\x00\x00\x00junk!!!"...)
			},
			keep: 3, reason: "checksum mismatch",
		},
		{
			name:   "bit flip in last record's data",
			damage: func(b []byte) []byte { b[last+headerSize] ^= 0x01; return b },
			keep:   2, reason: "checksum mismatch",
		},
		{
			name:   "bit flip in last record's checksum",
			damage: func(b []byte) []byte { b[last+4] ^= 0x80; return b },
			keep:   2, reason: "checksum mismatch",
		},
		{
			name:   "last record's length shrunk",
			damage: func(b []byte) []byte { b[last] = 1; return b },
			keep:   2, reason: "checksum mismatch",
		},
		{
			name:   "last record's length points past the end",
			damage: func(b []byte) []byte { b[last] = 200; return b },
			keep:   2, reason: "incomplete record",
		},
		{
			name: "last record's length is huge",
			damage: func(b []byte) []byte {
				copy(b[last:last+4], []byte{0xff, 0xff, 0xff, 0xff})
				return b
			},
			keep: 2, reason: "over the",
		},
		{
			// Documented behavior: everything from the first bad record on
			// is dropped, even valid records after it.
			name:   "bit flip in a middle record",
			damage: func(b []byte) []byte { b[middle+headerSize] ^= 0x01; return b },
			keep:   1, reason: "checksum mismatch",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := walPath(t)
			w, _ := mustOpen(t, path)
			mustAppend(t, w, good...)
			mustClose(t, w)

			clean, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			damaged := tc.damage(bytes.Clone(clean))
			if err := os.WriteFile(path, damaged, 0o600); err != nil {
				t.Fatal(err)
			}

			w, recs := mustOpen(t, path)
			checkRecords(t, recs, good[:tc.keep])

			validEnd := offsets[tc.keep]
			rec := w.Recovery()
			if rec.Records != tc.keep || rec.ValidBytes != validEnd ||
				rec.TruncatedBytes != int64(len(damaged))-validEnd {
				t.Errorf("Recovery() = %+v, want Records=%d ValidBytes=%d TruncatedBytes=%d",
					rec, tc.keep, validEnd, int64(len(damaged))-validEnd)
			}
			if !strings.Contains(rec.Reason, tc.reason) {
				t.Errorf("Recovery().Reason = %q, want it to mention %q", rec.Reason, tc.reason)
			}
			if size := fileSize(t, path); size != validEnd {
				t.Errorf("file is %d bytes after ReadAll, want damaged tail cut to %d", size, validEnd)
			}

			// New appends must land right after the valid prefix and be
			// readable after another restart.
			mustAppend(t, w, []byte("after recovery"))
			mustClose(t, w)

			w, recs = mustOpen(t, path)
			checkRecords(t, recs, append(good[:tc.keep:tc.keep], []byte("after recovery")))
			if rec := w.Recovery(); rec.TruncatedBytes != 0 {
				t.Errorf("second recovery cut %d bytes (%s), want a clean file", rec.TruncatedBytes, rec.Reason)
			}
		})
	}
}

func TestAppendBeforeReadAllFails(t *testing.T) {
	w, err := Open(walPath(t))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Append([]byte("too early")); !errors.Is(err, ErrNotRead) {
		t.Fatalf("Append before ReadAll = %v, want ErrNotRead", err)
	}
}

func TestAppendRejectsOversizedRecord(t *testing.T) {
	path := walPath(t)
	w, _ := mustOpen(t, path)
	err := w.Append([]byte("ok"), make([]byte, MaxRecordSize+1))
	if !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("Append(oversized) = %v, want ErrRecordTooLarge", err)
	}
	if size := fileSize(t, path); size != 0 {
		t.Fatalf("rejected batch wrote %d bytes, want nothing written", size)
	}
	// A rejected record is the caller's mistake, not a disk failure, so the
	// WAL keeps working.
	mustAppend(t, w, []byte("still works"))
	mustClose(t, w)
	_, recs := mustOpen(t, path)
	checkRecords(t, recs, bs("still works"))
}

func TestOperationsAfterClose(t *testing.T) {
	w, _ := mustOpen(t, walPath(t))
	mustClose(t, w)
	if err := w.Append([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Errorf("Append after Close = %v, want ErrClosed", err)
	}
	if _, err := w.ReadAll(); !errors.Is(err, ErrClosed) {
		t.Errorf("ReadAll after Close = %v, want ErrClosed", err)
	}
	if err := w.Close(); !errors.Is(err, ErrClosed) {
		t.Errorf("second Close = %v, want ErrClosed", err)
	}
}

func TestFailedWriteIsSticky(t *testing.T) {
	path := walPath(t)
	w, _ := mustOpen(t, path)
	mustAppend(t, w, []byte("durable"))

	// Simulate a disk failure by closing the file behind the WAL's back.
	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}
	first := w.Append([]byte("lost"))
	if first == nil {
		t.Fatal("Append on a broken file succeeded")
	}
	if second := w.Append([]byte("also lost")); second != first {
		t.Fatalf("second Append = %v, want the same sticky error %v", second, first)
	}
	if _, err := w.ReadAll(); err != first {
		t.Fatalf("ReadAll after failure = %v, want the sticky error", err)
	}

	// Reopening is the way back: everything acknowledged is still there.
	_, recs := mustOpen(t, path)
	checkRecords(t, recs, bs("durable"))
}

func TestOpenIsExclusive(t *testing.T) {
	if !locksSupported {
		t.Skip("file locking is not supported on this platform")
	}
	path := walPath(t)
	w, _ := mustOpen(t, path)

	if second, err := Open(path); !errors.Is(err, ErrLocked) {
		if second != nil {
			second.Close()
		}
		t.Fatalf("second Open = %v, want ErrLocked", err)
	}

	mustClose(t, w)
	third, err := Open(path)
	if err != nil {
		t.Fatalf("Open after Close = %v, want success", err)
	}
	third.Close()
}

func TestConcurrentAppends(t *testing.T) {
	const writers, perWriter = 8, 25
	path := walPath(t)
	w, _ := mustOpen(t, path)

	var wg sync.WaitGroup
	errs := make([]error, writers)
	for g := range writers {
		wg.Go(func() {
			for i := range perWriter {
				if err := w.Append([]byte(fmt.Sprintf("w%d-%03d", g, i))); err != nil {
					errs[g] = err
					return
				}
			}
		})
	}
	wg.Wait()
	for g, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", g, err)
		}
	}
	mustClose(t, w)

	_, recs := mustOpen(t, path)
	if len(recs) != writers*perWriter {
		t.Fatalf("got %d records, want %d", len(recs), writers*perWriter)
	}
	// Records from different writers interleave, but each writer's own
	// records must appear intact and in the order it appended them.
	next := make([]int, writers)
	for _, r := range recs {
		var g, i int
		if _, err := fmt.Sscanf(string(r), "w%d-%03d", &g, &i); err != nil {
			t.Fatalf("damaged record %q: %v", r, err)
		}
		if i != next[g] {
			t.Fatalf("writer %d: got record %d, want %d", g, i, next[g])
		}
		next[g]++
	}
}

// FuzzReadAll feeds arbitrary bytes to recovery. Whatever the file holds,
// ReadAll must not fail or panic, must return records that re-encode to
// exactly the kept prefix, and must leave a file that accepts new appends.
func FuzzReadAll(f *testing.F) {
	valid := append(frame([]byte("alpha")), frame([]byte("beta"))...)
	f.Add([]byte{})
	f.Add(valid)
	f.Add(valid[:len(valid)-1])
	f.Add(append(bytes.Clone(valid), 0x01, 0x02, 0x03))
	f.Add(make([]byte, 64))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "fuzz.wal")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		w, recs := mustOpen(t, path)
		rec := w.Recovery()

		if rec.Records != len(recs) {
			t.Fatalf("Recovery().Records = %d, ReadAll returned %d", rec.Records, len(recs))
		}
		if rec.ValidBytes < 0 || rec.ValidBytes > int64(len(data)) ||
			rec.ValidBytes+rec.TruncatedBytes != int64(len(data)) {
			t.Fatalf("Recovery() = %+v does not add up to %d input bytes", rec, len(data))
		}
		if (rec.TruncatedBytes == 0) != (rec.Reason == "") {
			t.Fatalf("Recovery() = %+v: a reason must be given exactly when bytes are cut", rec)
		}
		var rebuilt []byte
		for _, r := range recs {
			rebuilt = append(rebuilt, frame(r)...)
		}
		if !bytes.Equal(rebuilt, data[:rec.ValidBytes]) {
			t.Fatalf("returned records do not re-encode to the kept prefix")
		}
		if size := fileSize(t, path); size != rec.ValidBytes {
			t.Fatalf("file is %d bytes, want %d", size, rec.ValidBytes)
		}

		mustAppend(t, w, []byte("new"))
		mustClose(t, w)
		_, after := mustOpen(t, path)
		checkRecords(t, after, append(recs, []byte("new")))
	})
}

func BenchmarkAppend(b *testing.B) {
	for _, batch := range []int{1, 16} {
		b.Run(fmt.Sprintf("records-per-call=%d", batch), func(b *testing.B) {
			w, err := Open(filepath.Join(b.TempDir(), "bench.wal"))
			if err != nil {
				b.Fatal(err)
			}
			defer w.Close()
			if _, err := w.ReadAll(); err != nil {
				b.Fatal(err)
			}
			records := make([][]byte, batch)
			for i := range records {
				records[i] = bytes.Repeat([]byte("v"), 100)
			}
			b.SetBytes(int64(batch * 100))
			for b.Loop() {
				if err := w.Append(records...); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
